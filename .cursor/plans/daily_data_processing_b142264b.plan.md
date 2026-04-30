---
name: Daily Data Processing
overview: Process the downloaded TroveLedger daily Parquet files into a clean, queryable dataset for EDA and model training while preserving the raw files untouched.
todos:
  - id: design-processed-schema
    content: Define the processed daily OHLCV schema and partitioning strategy.
    status: pending
  - id: build-symbol-metadata
    content: Parse symbol lists and infer exchange/source-index metadata.
    status: pending
  - id: implement-silver-processor
    content: Create a processor that writes the partitioned silver Parquet dataset.
    status: pending
  - id: add-quality-report
    content: Add duplicate, date coverage, and OHLC sanity checks.
    status: pending
  - id: plan-gold-features
    content: Define model-training feature and label outputs separately from silver data.
    status: pending
isProject: false
---

# Daily Data Processing Recommendation

## Recommendation
Do not make only one giant Parquet file, and do not stop at one file per exchange. Use a partitioned Parquet dataset as the main processed format.

Recommended layout:

```text
data/raw/troveledger/                      # downloaded source, unchanged
data/processed/troveledger_daily/silver/   # canonical cleaned analytical dataset
data/processed/troveledger_daily/gold/     # model-specific training tables/windows
```

The main `silver` layer should be a Parquet dataset directory, not a single file:

```text
data/processed/troveledger_daily/silver/
  exchange=US/year=2024/part-000.parquet
  exchange=US/year=2025/part-000.parquet
  exchange=LSE/year=2024/part-000.parquet
  exchange=HKEX/year=2024/part-000.parquet
```

This gives you fast filtering for common EDA questions like “US names in 2024”, avoids thousands of tiny symbol files, and avoids forcing every workflow through one monolithic file.

## Why Not One File
A single Parquet file is acceptable for quick local EDA at this dataset size, but it becomes awkward for:
- incremental refreshes when new symbols/dates arrive,
- partial reads by exchange or date,
- parallel processing,
- training splits by market/date,
- avoiding rewrites of the whole dataset.

I would optionally create one convenience file later, e.g. `data/processed/troveledger_daily/gold/all_daily_sample_or_latest.parquet`, but not make it the source of truth.

## Why Not One File Per Exchange Only
One file per exchange is better than one global file, but still makes yearly refreshes and date filtering clumsy. Partitioning by `exchange` and `year` is a better default:
- `exchange` maps naturally to market regimes, currencies, holidays, and trading calendars.
- `year` keeps files from becoming too large and makes time-based splits easier.
- `symbol` should remain a column, not usually a top-level partition, because partitioning by symbol recreates the original small-file problem.

## Proposed Schema
Start with the source OHLCV columns and add analysis-friendly fields:

```text
symbol: string
exchange: string
region: string, optional
source_index: string, optional
currency: string, optional if inferable
time: int64
datetime_utc: timestamp[us, UTC]
date: date32
year: int16
open: float64
high: float64
low: float64
close: float64
volume: int64
```

Then add derived fields only if they are stable and broadly useful:

```text
log_return_1d: float64
return_1d: float64
dollar_volume: float64
adj_factor_flag: bool, optional later
```

Keep heavier model features, rolling windows, labels, and target horizons in `gold`, not `silver`.

## Metadata
Use the downloaded `Symbols/*.txt` files and ticker suffix conventions to build a small symbol metadata table:

```text
data/processed/troveledger_daily/symbols.parquet
```

Fields should include at least:
- `symbol`
- `source_index`
- `exchange`
- `region`
- `country`, if inferable

This metadata table can be joined into `silver`, and it also gives you a clean way to select universes for EDA/training.

## Processing Flow

```mermaid
flowchart TD
  rawFiles["Raw per-symbol Parquet files"] --> normalize["Normalize columns and dates"]
  symbolsTxt["Symbols text files"] --> metadata["Build symbol metadata"]
  metadata --> normalize
  normalize --> silverDataset["Partitioned silver dataset"]
  silverDataset --> eda["EDA queries"]
  silverDataset --> goldFeatures["Gold model features"]
  goldFeatures --> training["Training datasets"]
```

## Implementation Plan
1. Add a processing script, likely [`scripts/process_troveledger_daily.py`](scripts/process_troveledger_daily.py).
   - Read raw files from [`data/raw/troveledger`](data/raw/troveledger).
   - Normalize `time` into `datetime_utc`, `date`, and `year`.
   - Infer `exchange` from symbol suffixes and/or symbol-list membership.
   - Write a partitioned Parquet dataset under [`data/processed/troveledger_daily/silver`](data/processed/troveledger_daily/silver).

2. Add a metadata builder.
   - Parse [`data/raw/troveledger/Symbols/*.txt`](data/raw/troveledger/Symbols).
   - Produce [`data/processed/troveledger_daily/symbols.parquet`](data/processed/troveledger_daily/symbols.parquet).
   - Use this to assign source index/market metadata where possible.

3. Add quality checks.
   - Validate required columns.
   - Check duplicate `(symbol, date)` rows.
   - Check non-positive OHLC values and impossible OHLC relationships.
   - Report min/max dates and row counts by exchange.

4. Add optional gold outputs for model training.
   - Time-based train/validation/test split definitions.
   - Return/volatility targets such as `forward_return_1d`, `forward_return_5d`, or classification labels.
   - Rolling features in separate files so the silver dataset stays clean.

## Default Choice
Use a partitioned Parquet dataset by `exchange` and `year` as the canonical processed form. Keep raw per-symbol files unchanged, and create model-specific outputs separately after EDA clarifies the target task.