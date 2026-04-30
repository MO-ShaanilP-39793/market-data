# Market Data

Utilities for downloading daily OHLCV data from the public Hugging Face dataset
[`Traders-Lab/TroveLedger`](https://huggingface.co/datasets/Traders-Lab/TroveLedger).

## Dataset Shape

TroveLedger stores daily files at:

```text
Stock/<SYMBOL>/<SYMBOL>.days.valid.parquet
```

Each daily Parquet file uses this schema:

```text
symbol, time, open, high, low, close, volume
```

The `time` column is a Unix timestamp in UTC. Daily data is the recommended
adjusted resolution; the dataset card warns that intraday data may not be
suitable for split/dividend-sensitive backtests.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

The dataset is public, so an HF token is not required for these downloads.

## Direct Hugging Face CLI Download

If you only need the raw daily Parquet files, use the Hugging Face CLI:

```bash
hf download Traders-Lab/TroveLedger \
  --repo-type dataset \
  --include "Stock/*/*.days.valid.parquet" \
  --include "Symbols/*.txt" \
  --local-dir data/raw/troveledger
```

This avoids downloading the much larger hourly and minute files.

## Python Downloader

Download selected symbols:

```bash
python scripts/download_troveledger_daily.py --symbols AAPL MSFT NVDA
```

Download all daily files:

```bash
python scripts/download_troveledger_daily.py --all
```

The all-symbol download lists daily files first and downloads them one at a time.
If it is interrupted, rerun the same command; completed files under
`data/raw/troveledger` are skipped.

Download selected symbols and combine them into one Parquet file:

```bash
python scripts/download_troveledger_daily.py \
  --symbols AAPL MSFT \
  --combine data/processed/troveledger_daily.parquet
```

Use a custom download directory:

```bash
python scripts/download_troveledger_daily.py \
  --symbols AAPL \
  --output-dir data/raw/troveledger
```

The script validates downloaded files by checking the required OHLCV columns and
printing row counts plus date coverage for sampled files.

## Coverage Summary Reports

After downloading, generate summary reports for exchange coverage, row counts,
and time coverage:

```bash
python scripts/summarize_troveledger_daily.py
```

The script writes reports to `data/processed/troveledger_daily/reports/`:

- `overall_summary.md`
- `symbol_coverage.csv`
- `exchange_summary.csv`
- `source_index_summary.csv`

## Slow Or Stuck Downloads

If a bulk download appears stuck, stop it with `Ctrl-C` and rerun:

```bash
python scripts/download_troveledger_daily.py --all
```

The script disables Hugging Face Xet transfers by default because Xet can stall
near the end of large downloads on some networks. To opt back into Xet:

```bash
python scripts/download_troveledger_daily.py --all --use-xet
```

## TLS Certificate Issues

If downloads fail with `CERTIFICATE_VERIFY_FAILED`, reinstall dependencies so
the script can use the OS certificate store:

```bash
pip install -r requirements.txt
```

Then retry:

```bash
python scripts/download_troveledger_daily.py --all
```

If your network uses a custom corporate or proxy certificate, pass its CA bundle:

```bash
python scripts/download_troveledger_daily.py \
  --all \
  --ca-bundle /path/to/company-ca-bundle.pem
```

You can also set it once for the shell:

```bash
export TROVELEDGER_CA_BUNDLE=/path/to/company-ca-bundle.pem
python scripts/download_troveledger_daily.py --all
```

## Data And License Notes

Downloaded data is written under `data/raw/` and combined outputs under
`data/processed/`; both are ignored by git.

The TroveLedger card describes the dataset as sourced from Yahoo Finance via
`yfinance` and provided solely for non-commercial research and educational use.
Verify the upstream license and source-provider terms before using the data.
