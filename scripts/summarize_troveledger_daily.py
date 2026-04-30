#!/usr/bin/env python3
"""Summarize downloaded TroveLedger daily OHLCV files."""

from __future__ import annotations

import argparse
import csv
import re
import sys
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

import pyarrow.parquet as pq


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RAW_DIR = PROJECT_ROOT / "data/raw/troveledger"
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "data/processed/troveledger_daily/reports"
REQUIRED_COLUMNS = ("symbol", "time", "open", "high", "low", "close", "volume")

EXCHANGE_NAME_BY_CODE = {
    "AMS": "Euronext Amsterdam",
    "ASX": "Australian Securities Exchange",
    "BRU": "Euronext Brussels",
    "GER": "Xetra",
    "LSE": "London Stock Exchange",
    "NMS": "NASDAQ",
    "NSI": "National Stock Exchange of India",
    "NYQ": "New York Stock Exchange",
    "PAR": "Euronext Paris",
    "STO": "Nasdaq Stockholm",
    "SWX": "SIX Swiss Exchange",
    "TOR": "Toronto Stock Exchange",
}

EXCHANGE_BY_SUFFIX = {
    ".AS": "Euronext Amsterdam",
    ".AX": "Australian Securities Exchange",
    ".BR": "Euronext Brussels",
    ".DE": "Xetra",
    ".HE": "Nasdaq Helsinki",
    ".HK": "Hong Kong Stock Exchange",
    ".L": "London Stock Exchange",
    ".MC": "Bolsa de Madrid",
    ".MI": "Borsa Italiana",
    ".NS": "National Stock Exchange of India",
    ".PA": "Euronext Paris",
    ".ST": "Nasdaq Stockholm",
    ".SW": "SIX Swiss Exchange",
    ".TO": "Toronto Stock Exchange",
}

US_EXCHANGE_CODES = {"NMS", "NYQ", "ASE", "PCX", "NGM", "NCM"}


@dataclass
class SymbolMetadata:
    symbol: str
    exchanges: set[str]
    exchange_codes: set[str]
    source_indexes: set[str]
    company_names: set[str]
    sectors: set[str]
    industries: set[str]


@dataclass
class SymbolSummary:
    symbol: str
    exchange: str
    exchange_codes: str
    source_indexes: str
    company_name: str
    sector: str
    industry: str
    rows: int
    start_date: str
    end_date: str
    calendar_days: int
    path: str


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compute summary reports for TroveLedger daily Parquet files."
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=DEFAULT_RAW_DIR,
        help=f"Downloaded TroveLedger root. Default: {DEFAULT_RAW_DIR}",
    )
    parser.add_argument(
        "--reports-dir",
        type=Path,
        default=DEFAULT_REPORTS_DIR,
        help=f"Output directory for CSV reports. Default: {DEFAULT_REPORTS_DIR}",
    )
    return parser.parse_args()


def clean_join(values: set[str]) -> str:
    return ";".join(sorted(value for value in values if value))


def parse_symbol_line(line: str) -> tuple[str, str, list[str]] | None:
    stripped = line.strip()
    if not stripped or stripped.startswith("#"):
        return None

    symbol_part, _, comment = stripped.partition("#")
    symbol = symbol_part.strip()
    if not symbol:
        return None

    exchange_code = ""
    details: list[str] = []
    comment = comment.strip()
    if comment:
        first_field, *rest = [part.strip() for part in comment.split("|")]
        details = rest
        if "::" in first_field:
            exchange_code, company_name = first_field.split("::", 1)
            details.insert(0, company_name.strip())
        else:
            details.insert(0, first_field)

    return symbol, exchange_code.strip(), details


def exchange_from_symbol(symbol: str) -> str:
    for suffix, exchange in sorted(EXCHANGE_BY_SUFFIX.items(), key=lambda item: -len(item[0])):
        if symbol.endswith(suffix):
            return exchange
    return "United States"


def exchange_from_code_or_symbol(exchange_code: str, symbol: str) -> str:
    if exchange_code in EXCHANGE_NAME_BY_CODE:
        return EXCHANGE_NAME_BY_CODE[exchange_code]
    if exchange_code in US_EXCHANGE_CODES:
        return "United States"
    return exchange_from_symbol(symbol)


def parse_symbol_metadata(symbols_dir: Path) -> dict[str, SymbolMetadata]:
    metadata: dict[str, SymbolMetadata] = {}

    for path in sorted(symbols_dir.glob("*.txt")):
        source_index = path.stem
        with path.open("r", encoding="utf-8") as handle:
            for line in handle:
                parsed = parse_symbol_line(line)
                if parsed is None:
                    continue

                symbol, exchange_code, details = parsed
                item = metadata.setdefault(
                    symbol,
                    SymbolMetadata(
                        symbol=symbol,
                        exchanges=set(),
                        exchange_codes=set(),
                        source_indexes=set(),
                        company_names=set(),
                        sectors=set(),
                        industries=set(),
                    ),
                )
                item.source_indexes.add(source_index)
                if exchange_code:
                    item.exchange_codes.add(exchange_code)
                item.exchanges.add(exchange_from_code_or_symbol(exchange_code, symbol))

                if len(details) >= 1:
                    item.company_names.add(details[0])
                if len(details) >= 2:
                    item.sectors.add(details[1])
                if len(details) >= 3:
                    item.industries.add(details[2])

    return metadata


def parquet_files(raw_dir: Path) -> list[Path]:
    stock_dir = raw_dir / "Stock"
    return sorted(stock_dir.glob("*/*.days.valid.parquet"))


def unix_seconds_to_date(value: int | float | None) -> str:
    if value is None:
        return ""
    return datetime.fromtimestamp(value, tz=timezone.utc).date().isoformat()


def time_range_from_metadata(parquet_file: pq.ParquetFile) -> tuple[int | float | None, int | float | None]:
    schema_names = parquet_file.schema_arrow.names
    time_index = schema_names.index("time")
    min_time: int | float | None = None
    max_time: int | float | None = None

    for row_group_index in range(parquet_file.metadata.num_row_groups):
        row_group = parquet_file.metadata.row_group(row_group_index)
        stats = row_group.column(time_index).statistics
        if stats is None or stats.min is None or stats.max is None:
            return None, None
        min_time = stats.min if min_time is None else min(min_time, stats.min)
        max_time = stats.max if max_time is None else max(max_time, stats.max)

    return min_time, max_time


def fallback_time_range(path: Path) -> tuple[int | float | None, int | float | None]:
    table = pq.read_table(path, columns=["time"])
    times = [value for value in table.column("time").to_pylist() if value is not None]
    if not times:
        return None, None
    return min(times), max(times)


def summarize_parquet(path: Path, metadata: dict[str, SymbolMetadata], raw_dir: Path) -> SymbolSummary:
    parquet_file = pq.ParquetFile(path)
    schema_columns = set(parquet_file.schema_arrow.names)
    missing = [column for column in REQUIRED_COLUMNS if column not in schema_columns]
    if missing:
        raise ValueError(f"{path} is missing required columns: {', '.join(missing)}")

    symbol = path.parent.name
    item = metadata.get(symbol)
    min_time, max_time = time_range_from_metadata(parquet_file)
    if min_time is None or max_time is None:
        min_time, max_time = fallback_time_range(path)

    start_date = unix_seconds_to_date(min_time)
    end_date = unix_seconds_to_date(max_time)
    calendar_days = 0
    if start_date and end_date:
        start = datetime.fromisoformat(start_date).date()
        end = datetime.fromisoformat(end_date).date()
        calendar_days = (end - start).days + 1

    return SymbolSummary(
        symbol=symbol,
        exchange=clean_join(item.exchanges) if item else exchange_from_symbol(symbol),
        exchange_codes=clean_join(item.exchange_codes) if item else "",
        source_indexes=clean_join(item.source_indexes) if item else "",
        company_name=clean_join(item.company_names) if item else "",
        sector=clean_join(item.sectors) if item else "",
        industry=clean_join(item.industries) if item else "",
        rows=parquet_file.metadata.num_rows,
        start_date=start_date,
        end_date=end_date,
        calendar_days=calendar_days,
        path=str(path.relative_to(raw_dir)),
    )


def write_csv(path: Path, rows: list[dict[str, object]], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def split_multi(value: str) -> list[str]:
    return [part for part in value.split(";") if part]


def aggregate_by_exchange(summaries: list[SymbolSummary]) -> list[dict[str, object]]:
    grouped: dict[str, list[SymbolSummary]] = defaultdict(list)
    for summary in summaries:
        exchanges = split_multi(summary.exchange) or ["Unknown"]
        for exchange in exchanges:
            grouped[exchange].append(summary)

    rows: list[dict[str, object]] = []
    for exchange, items in sorted(grouped.items()):
        row_counts = [item.rows for item in items]
        rows.append(
            {
                "exchange": exchange,
                "stocks": len({item.symbol for item in items}),
                "rows": sum(row_counts),
                "median_rows_per_stock": int(median(row_counts)) if row_counts else 0,
                "min_start_date": min((item.start_date for item in items if item.start_date), default=""),
                "max_end_date": max((item.end_date for item in items if item.end_date), default=""),
                "source_indexes": clean_join(
                    {source for item in items for source in split_multi(item.source_indexes)}
                ),
            }
        )
    return rows


def aggregate_by_source_index(summaries: list[SymbolSummary]) -> list[dict[str, object]]:
    grouped: dict[str, list[SymbolSummary]] = defaultdict(list)
    for summary in summaries:
        sources = split_multi(summary.source_indexes) or ["Unmapped"]
        for source in sources:
            grouped[source].append(summary)

    rows: list[dict[str, object]] = []
    for source, items in sorted(grouped.items()):
        rows.append(
            {
                "source_index": source,
                "stocks": len({item.symbol for item in items}),
                "rows": sum(item.rows for item in items),
                "min_start_date": min((item.start_date for item in items if item.start_date), default=""),
                "max_end_date": max((item.end_date for item in items if item.end_date), default=""),
                "exchanges": clean_join({exchange for item in items for exchange in split_multi(item.exchange)}),
            }
        )
    return rows


def write_overall_summary(path: Path, summaries: list[SymbolSummary]) -> None:
    total_rows = sum(summary.rows for summary in summaries)
    exchanges = {exchange for summary in summaries for exchange in split_multi(summary.exchange)}
    source_indexes = {source for summary in summaries for source in split_multi(summary.source_indexes)}
    start_date = min((summary.start_date for summary in summaries if summary.start_date), default="")
    end_date = max((summary.end_date for summary in summaries if summary.end_date), default="")

    lines = [
        "# TroveLedger Daily Summary",
        "",
        f"- Stocks: {len({summary.symbol for summary in summaries}):,}",
        f"- Rows: {total_rows:,}",
        f"- Exchanges: {len(exchanges):,}",
        f"- Source indexes: {len(source_indexes):,}",
        f"- Earliest date: {start_date or 'unknown'}",
        f"- Latest date: {end_date or 'unknown'}",
        "",
        "Generated reports:",
        "- `symbol_coverage.csv`",
        "- `exchange_summary.csv`",
        "- `source_index_summary.csv`",
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def natural_symbol_key(summary: SymbolSummary) -> tuple[str, str]:
    return (re.sub(r"\d+", lambda match: match.group(0).zfill(12), summary.symbol), summary.symbol)


def main() -> int:
    args = parse_args()
    raw_dir = args.raw_dir
    reports_dir = args.reports_dir

    files = parquet_files(raw_dir)
    if not files:
        print(f"Error: no daily Parquet files found under {raw_dir / 'Stock'}", file=sys.stderr)
        return 1

    metadata = parse_symbol_metadata(raw_dir / "Symbols")
    summaries: list[SymbolSummary] = []
    failures: list[str] = []

    for index, path in enumerate(files, start=1):
        print(f"[{index}/{len(files)}] scanning {path.parent.name}", flush=True)
        try:
            summaries.append(summarize_parquet(path, metadata=metadata, raw_dir=raw_dir))
        except Exception as exc:  # noqa: BLE001 - keep report generation moving.
            failures.append(f"{path}: {exc}")

    summaries.sort(key=natural_symbol_key)

    write_csv(
        reports_dir / "symbol_coverage.csv",
        [summary.__dict__ for summary in summaries],
        [
            "symbol",
            "exchange",
            "exchange_codes",
            "source_indexes",
            "company_name",
            "sector",
            "industry",
            "rows",
            "start_date",
            "end_date",
            "calendar_days",
            "path",
        ],
    )
    write_csv(
        reports_dir / "exchange_summary.csv",
        aggregate_by_exchange(summaries),
        [
            "exchange",
            "stocks",
            "rows",
            "median_rows_per_stock",
            "min_start_date",
            "max_end_date",
            "source_indexes",
        ],
    )
    write_csv(
        reports_dir / "source_index_summary.csv",
        aggregate_by_source_index(summaries),
        ["source_index", "stocks", "rows", "min_start_date", "max_end_date", "exchanges"],
    )
    write_overall_summary(reports_dir / "overall_summary.md", summaries)

    if failures:
        (reports_dir / "failures.txt").write_text("\n".join(failures) + "\n", encoding="utf-8")
        print(f"Completed with {len(failures)} failures. See {reports_dir / 'failures.txt'}")

    print(f"Wrote reports to {reports_dir}")
    print(f"Stocks: {len({summary.symbol for summary in summaries}):,}")
    print(f"Rows: {sum(summary.rows for summary in summaries):,}")
    return 0 if not failures else 2


if __name__ == "__main__":
    raise SystemExit(main())
