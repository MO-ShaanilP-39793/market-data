---
name: Global OHLCV Dataset
overview: Build an MVP data pipeline for daily global equity OHLCVA data, starting with free/private-use sources and publishing normalized Parquet shards to a private Hugging Face dataset repo. The design prioritizes provenance, symbol identity, repeatable refreshes, and a future licensing review before any public release.
todos:
  - id: project-skeleton
    content: Set up a Python data project with CLI commands, source configs, and local data directories.
    status: pending
  - id: reference-data
    content: Implement ISO MIC ingestion and internal instrument/exchange metadata model.
    status: pending
  - id: india-adapters
    content: Build NSE and BSE official bhavcopy/UDiFF download and normalization adapters.
    status: pending
  - id: global-adapters
    content: Build Stooq, Baostock, AkShare, and private Yahoo fallback adapters.
    status: pending
  - id: validation
    content: Add schema, coverage, duplicate, OHLC, and cross-source quality checks.
    status: pending
  - id: hf-publisher
    content: Write sharded Parquet and upload normalized data to a private Hugging Face dataset repo.
    status: pending
  - id: mvp-backfill
    content: Run bounded MVP backfills, inspect quality reports, then scale to full history.
    status: pending
isProject: false
---

# Global Daily Equity OHLCVA Dataset Plan

## Scope And Assumptions

- First target is a private Hugging Face dataset for research groundwork, not a public redistributable dataset.
- MVP coverage starts with India, US, major Europe, Japan, Hong Kong, and China A-shares, then expands by adding source adapters.
- Treat `OHLCVA` as `open`, `high`, `low`, `close`, `volume`, `adjusted_close`; when a source provides traded value/turnover, store it separately as `amount`.
- Workspace currently has no implementation beyond `.cursor/settings.json`, so this can be built as a small Python data project from scratch.

## Source Strategy

Use a ranked source plan so each market has a primary adapter, fallback adapter, and explicit license/provenance metadata.

- India NSE: use official NSE historical reports and bhavcopy archives. For post-July 2024, prefer `CM-UDiFF Common Bhavcopy Final`; for older history, support legacy daily/monthly archives and security-wise historical price-volume data.
- India BSE: use official BSE latest and historical bhavcopy pages. For post-July 2024, prefer Equity UDiFF files; for older history, support historical bhavcopy and historical stock prices, including the 1988-1990 historical page where available.
- Broad global bootstrap: use Stooq daily historical ASCII bundles for US, UK, Japan, Hong Kong, Poland, world indices, and any exchange folders it exposes. Stooq is useful for breadth but has CAPTCHA/no official API and adjusted-close ambiguity, so it should be a bulk seed source, not the only truth.
- US and Europe fallback: use `yfinance`/Yahoo only for private research backfills and gap checks, because the library is open source but Yahoo data rights are personal/research oriented and not suitable for public redistribution without review.
- China A-shares: use Baostock as primary for long daily A-share history, with AkShare as secondary/fallback for Eastmoney/Sina-style feeds and broader China/HK access.
- Reference data: use ISO 10383 MIC codes for exchange normalization and OpenFIGI for optional ISIN/ticker-to-FIGI enrichment where rate limits allow.

## Dataset Model

Create a normalized, source-aware schema rather than one giant ticker CSV.

- `prices_daily`: one row per source/instrument/trading date with `instrument_id`, `date`, `open`, `high`, `low`, `close`, `adjusted_close`, `volume`, `amount`, `currency`, `source`, `exchange_mic`, `raw_symbol`, `source_row_hash`, `ingested_at`, and quality flags.
- `instruments`: stable internal instrument IDs with raw symbol aliases, exchange MIC, country, currency, ISIN/FIGI when known, listing status, source-specific identifiers, and validity dates where available.
- `exchanges`: ISO MIC metadata, country, timezone, source coverage status, and calendar notes.
- `source_manifests`: every downloaded file/API batch with URL, source name, retrieval time, checksum, source terms note, parser version, row counts, and validation summary.
- Keep raw downloads locally under `raw/` and publish normalized Parquet first. If raw files need to be preserved on Hugging Face, use a separate private raw mirror repo.

## Pipeline Architecture

Build a Python project using `uv`, `polars` or `duckdb` plus `pyarrow`, and `huggingface_hub`.

```mermaid
flowchart LR
    sourceAdapters[Source Adapters] --> rawStore[Raw Files And Manifests]
    rawStore --> normalizer[Normalize And Map Symbols]
    normalizer --> qualityChecks[Quality Checks]
    qualityChecks --> parquetWriter[Partitioned Parquet Shards]
    parquetWriter --> hfPrivateRepo[Private Hugging Face Dataset]
    refData[ISO MIC And OpenFIGI] --> normalizer
```

- Source adapters expose a common interface: discover symbols/files, download ranges, parse raw rows, emit normalized records, and write manifests.
- Use DuckDB/Polars for streaming transforms so the pipeline can handle larger-than-memory data.
- Partition Parquet by coarse dimensions such as `dataset=prices_daily/source=<source>/exchange_mic=<mic>/year=<yyyy>/`, while controlling file counts.
- Write shards around 500 MB where possible and keep row groups reasonable for Hugging Face viewer/query performance.
- Upload with `huggingface_hub` `upload_large_folder` or `datasets.push_to_hub(private=True)` depending on whether data is already written as Parquet.

## Quality And Validation

Add validation before any upload.

- Schema checks: required fields, types, timezone/date normalization, currency presence, non-negative volume, and valid OHLC relationships where applicable.
- Coverage checks: first/last date per instrument, missing trading days against exchange calendars, duplicate rows, zero-volume patterns, and abrupt price jumps.
- Cross-source checks: compare overlapping data between official exchange bhavcopies, Stooq, Yahoo, Baostock, and AkShare for a sample of symbols.
- Corporate action handling: store adjusted and unadjusted fields separately when possible; mark unknown adjustment semantics explicitly instead of mixing them silently.
- Provenance checks: every normalized row should trace back to a source manifest and raw file/API batch.

## MVP Implementation Sequence

1. Create the project skeleton: `pyproject.toml`, `src/market_data/`, `configs/sources.yaml`, `data/`, and CLI commands for `download`, `normalize`, `validate`, and `push-hf`.
2. Implement reference-data loaders first: ISO MIC ingestion, source config, exchange calendar metadata, and instrument ID generation.
3. Implement India adapters: NSE UDiFF/legacy bhavcopy and BSE UDiFF/historical bhavcopy, because official exchange files give the cleanest provenance.
4. Implement Stooq bulk adapter for US/UK/JP/HK/Europe bootstrap data, including manual CAPTCHA download support if needed: the pipeline should accept downloaded zip files rather than depending on brittle scraping.
5. Implement China adapter: Baostock daily A-share history first, then AkShare fallback for missing or broader symbols.
6. Implement private Hugging Face publisher with a dataset card that clearly says private research dataset, lists sources, warns about redistribution rights, and documents schema.
7. Run MVP backfill on a bounded subset first: NSE, BSE, S&P 500/Nasdaq sample, LSE sample, Xetra/Euronext sample, JP/HK sample, and China A-share sample.
8. Expand to full-history full-universe runs once validation and storage estimates are acceptable.

## Hugging Face Repo Layout

Use one private dataset repo with multiple configs or documented data directories.

- `README.md`: dataset card, schema, source notices, private-use warning, update cadence, and known limitations.
- `data/prices_daily/source=<source>/exchange_mic=<mic>/year=<yyyy>/*.parquet`: normalized daily bars.
- `data/instruments/*.parquet`: instrument master and symbol aliases.
- `data/exchanges/*.parquet`: MIC and exchange metadata.
- `data/source_manifests/*.parquet`: download and parse manifests.
- `samples/`: tiny CSV/Parquet samples safe for quick inspection.

## Risks And Decisions To Defer

- Public release is blocked until licensing is reviewed source by source; Yahoo-derived data should remain private unless cleared.
- Stooq bulk downloads may require manual CAPTCHA handling, so the adapter should support “download outside, ingest local zip.”
- Adjusted prices vary by source. Do not train on mixed adjustment semantics until each row has an explicit adjustment flag.
- Global symbol identity will be imperfect at first. Use internal IDs plus source aliases immediately, then enrich with ISIN/FIGI over time.
- “All exchanges” is best handled as a continuously expanding source registry, not a one-time complete download.