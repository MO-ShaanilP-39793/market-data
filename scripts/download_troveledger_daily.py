#!/usr/bin/env python3
"""Download daily OHLCV Parquet files from Traders-Lab/TroveLedger."""

from __future__ import annotations

import argparse
import importlib
import os
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Sequence

import pandas as pd
import pyarrow.parquet as pq


DATASET_ID = "Traders-Lab/TroveLedger"
DEFAULT_OUTPUT_DIR = Path("data/raw/troveledger")
REQUIRED_COLUMNS = ("symbol", "time", "open", "high", "low", "close", "volume")


@dataclass(frozen=True)
class FileSummary:
    path: Path
    symbol: str
    rows: int
    start: datetime | None
    end: datetime | None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download daily TroveLedger OHLCV Parquet files from Hugging Face."
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--all",
        action="store_true",
        help="Download every Stock/*/*.days.valid.parquet file.",
    )
    mode.add_argument(
        "--symbols",
        nargs="+",
        metavar="SYMBOL",
        help="Download one or more symbols, for example AAPL MSFT NVDA.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Local download directory. Default: {DEFAULT_OUTPUT_DIR}",
    )
    parser.add_argument(
        "--combine",
        type=Path,
        help="Optional output Parquet path for combined daily rows from this run.",
    )
    parser.add_argument(
        "--revision",
        default="main",
        help="Dataset revision, branch, or commit SHA. Default: main",
    )
    parser.add_argument(
        "--max-validate",
        type=int,
        default=20,
        help="Maximum number of downloaded files to validate in detail. Default: 20",
    )
    parser.add_argument(
        "--ca-bundle",
        type=Path,
        default=os.environ.get("TROVELEDGER_CA_BUNDLE"),
        help=(
            "Optional CA bundle path for environments with custom TLS inspection. "
            "Can also be set with TROVELEDGER_CA_BUNDLE."
        ),
    )
    parser.add_argument(
        "--use-xet",
        action="store_true",
        help="Use Hugging Face Xet transfers. By default Xet is disabled for reliability.",
    )
    return parser.parse_args()


def configure_tls(ca_bundle: Path | None) -> None:
    if ca_bundle:
        bundle = Path(ca_bundle).expanduser().resolve()
        if not bundle.exists():
            raise FileNotFoundError(f"CA bundle does not exist: {bundle}")
        os.environ["SSL_CERT_FILE"] = str(bundle)
        os.environ["REQUESTS_CA_BUNDLE"] = str(bundle)
        return

    truststore = importlib.import_module("truststore") if importlib.util.find_spec("truststore") else None
    if truststore is None:
        return

    # Prefer the OS trust store so corporate/root certs installed on macOS work.
    truststore.inject_into_ssl()


def configure_hf_transport(use_xet: bool) -> None:
    if not use_xet:
        os.environ.setdefault("HF_HUB_DISABLE_XET", "1")


def symbol_to_repo_path(symbol: str) -> str:
    normalized = symbol.strip().upper()
    if not normalized:
        raise ValueError("Symbol values cannot be empty.")
    return f"Stock/{normalized}/{normalized}.days.valid.parquet"


def repo_path_to_local_path(output_dir: Path, repo_path: str) -> Path:
    return output_dir / repo_path


def list_daily_repo_paths(revision: str) -> list[str]:
    from huggingface_hub import HfApi

    api = HfApi()
    paths: list[str] = []
    for item in api.list_repo_tree(
        repo_id=DATASET_ID,
        repo_type="dataset",
        revision=revision,
        path_in_repo="Stock",
        recursive=True,
    ):
        path = getattr(item, "path", "")
        if path.endswith(".days.valid.parquet"):
            paths.append(path)
    return sorted(paths)


def download_repo_paths(repo_paths: Sequence[str], output_dir: Path, revision: str) -> list[Path]:
    from huggingface_hub import hf_hub_download

    downloaded: list[Path] = []
    total = len(repo_paths)

    for index, repo_path in enumerate(repo_paths, start=1):
        local_path = repo_path_to_local_path(output_dir, repo_path)
        if local_path.exists():
            print(f"[{index}/{total}] already exists: {repo_path}", flush=True)
            downloaded.append(local_path)
            continue

        print(f"[{index}/{total}] downloading: {repo_path}", flush=True)
        resolved_path = hf_hub_download(
            repo_id=DATASET_ID,
            repo_type="dataset",
            revision=revision,
            filename=repo_path,
            local_dir=output_dir,
        )
        downloaded.append(Path(resolved_path))

    return downloaded


def download_all(output_dir: Path, revision: str) -> list[Path]:
    repo_paths = list_daily_repo_paths(revision=revision)
    if not repo_paths:
        raise RuntimeError("No daily Parquet files found in the dataset repo.")
    print(f"Found daily files: {len(repo_paths)}", flush=True)
    return download_repo_paths(repo_paths, output_dir=output_dir, revision=revision)


def download_symbols(symbols: Iterable[str], output_dir: Path, revision: str) -> list[Path]:
    downloaded: list[Path] = []
    missing: list[str] = []

    for symbol in symbols:
        repo_path = symbol_to_repo_path(symbol)
        try:
            local_path = download_repo_paths([repo_path], output_dir=output_dir, revision=revision)[0]
        except Exception as exc:  # noqa: BLE001 - keep CLI errors actionable.
            missing.append(f"{symbol}: {exc}")
            continue
        downloaded.append(Path(local_path))

    if missing:
        details = "\n".join(f"  - {item}" for item in missing)
        raise RuntimeError(f"Failed to download some symbols:\n{details}")

    return downloaded


def unix_seconds_to_utc(value: int | float | None) -> datetime | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value, tz=timezone.utc)


def summarize_file(path: Path) -> FileSummary:
    parquet_file = pq.ParquetFile(path)
    schema_columns = set(parquet_file.schema_arrow.names)
    missing = [column for column in REQUIRED_COLUMNS if column not in schema_columns]
    if missing:
        raise ValueError(f"{path} is missing required columns: {', '.join(missing)}")

    table = pq.read_table(path, columns=["symbol", "time"])
    times = table.column("time").to_pylist()
    symbols = table.column("symbol").to_pylist()
    non_null_times = [value for value in times if value is not None]
    symbol = next((value for value in symbols if value), path.parent.name)

    return FileSummary(
        path=path,
        symbol=str(symbol),
        rows=table.num_rows,
        start=unix_seconds_to_utc(min(non_null_times)) if non_null_times else None,
        end=unix_seconds_to_utc(max(non_null_times)) if non_null_times else None,
    )


def validate_files(paths: list[Path], max_validate: int) -> list[FileSummary]:
    if not paths:
        raise RuntimeError("No daily Parquet files were downloaded.")

    sample = paths[: max(0, max_validate)]
    summaries = [summarize_file(path) for path in sample]

    print(f"Downloaded daily files: {len(paths)}")
    print(f"Validated files: {len(summaries)}")
    for summary in summaries:
        start = summary.start.date().isoformat() if summary.start else "unknown"
        end = summary.end.date().isoformat() if summary.end else "unknown"
        print(f"  {summary.symbol}: {summary.rows:,} rows, {start} to {end}")

    if len(paths) > len(summaries):
        remaining = len(paths) - len(summaries)
        print(f"Skipped detailed validation for {remaining} additional files.")

    return summaries


def combine_files(paths: list[Path], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    frames = []
    for path in paths:
        frame = pd.read_parquet(path)
        frame["datetime_utc"] = pd.to_datetime(frame["time"], unit="s", utc=True)
        frame["date"] = frame["datetime_utc"].dt.date
        frames.append(frame)

    combined = pd.concat(frames, ignore_index=True)
    combined = combined.sort_values(["symbol", "time"]).reset_index(drop=True)
    combined.to_parquet(output_path, index=False)
    print(f"Combined rows: {len(combined):,}")
    print(f"Wrote combined Parquet: {output_path}")


def main() -> int:
    args = parse_args()
    output_dir = args.output_dir

    try:
        configure_tls(args.ca_bundle)
        configure_hf_transport(args.use_xet)

        if args.all:
            downloaded = download_all(output_dir=output_dir, revision=args.revision)
        else:
            downloaded = download_symbols(
                symbols=args.symbols,
                output_dir=output_dir,
                revision=args.revision,
            )

        validate_files(downloaded, max_validate=args.max_validate)

        if args.combine:
            combine_files(downloaded, args.combine)

    except Exception as exc:  # noqa: BLE001 - CLI should report concise failures.
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
