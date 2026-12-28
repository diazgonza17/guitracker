# guitracker

Daily price-ingestion pipeline for financial assets (stocks/CEDEARs, crypto, FX).
It fetches closing prices from external providers, normalizes them, and upserts
them into a Postgres table. Runs unattended via GitHub Actions.

## How it works

```
assets.json  ─►  fetch  ─►  out/*.csv  ─►  sync  ─►  Postgres (prices_snapshots)
(catalog)       (download,   (artifact)    (diff +
                cache, retry)              upsert)
```

There is one pipeline per data source, each a `fetch` + `sync` pair orchestrated
by `run_daily`:

- **`yahoo_finance/`** — uses the `yfinance` library. For assets with a `yfinance_symbol`.
- **`twelvedata/`** — uses the Twelve Data HTTP API. For assets with a `twelvedata_symbol`.

Shared logic lives in **`utils/`**: asset loading, caching, CSV validation, env
parsing, retry/backoff, the price diff, and logging.

### The data model

- **`assets.json`** is the source of truth: a list of assets, each mapping a
  logical `asset_id` + `account_id` to a provider symbol.
- **fetch** downloads recent daily closes, writes a per-asset CSV cache (24h TTL)
  and a combined `out/<source>_prices.csv`.
- **sync** validates that CSV, compares each `(as_of_date, asset_id, account_id)`
  against the `prices_snapshots` table, and inserts/updates only what changed.
  Every run appends a JSONL audit log under `out/`.

The `prices_snapshots` table is keyed on `(as_of_date, asset_id, account_id)`
(the `ON CONFLICT` target of the upsert). Note: the table DDL is not yet
versioned in this repo — see the open items below.

## Adding an asset

Add an entry to `assets.json`. Required for every asset:

```json
{ "asset_id": "AAPL", "account_id": "bullmarket", "quote_currency": "ARS" }
```

`quote_currency` must be `ARS` or `USD`. Then add the fields for its source:

- **Yahoo Finance:** add `"yfinance_symbol": "AAPL.BA"`.
- **Twelve Data:** add `"twelvedata_symbol": "BTC/USD"` and, if needed,
  `"twelvedata_exchange": "BINANCE"` (use `""` for FX pairs like `USD/ARS`).

## Running locally

Use Python 3.12, the version the workflows run. Create the environment and install
the app and test dependencies:

```bash
python -m venv .venv
source .venv/Scripts/activate   # Windows, Git Bash
# source .venv/bin/activate     # macOS or Linux
python -m pip install -r requirements.txt -r requirements-dev.txt
```

Run the same install command again when the requirements files change. If pip
fails with `CERTIFICATE_VERIFY_FAILED` because an antivirus inspects connections,
add `--use-feature=truststore` so pip uses the system certificates. Do not disable
certificate verification.

[Run the tests](#tests) to check the setup. To fetch and sync one source, set the
[environment variables](#environment-variables) first. This writes to the database:

```bash
python -m yahoo_finance.run_daily
python -m twelvedata.run_daily
```

## Metabase dashboards

The dashboards related to this project live in a shared Metabase application
database on Neon. See the [local Metabase setup guide](docs/metabase-setup.md)
for the reproducible Windows installation.

### Environment variables

| Var                       | Used by          | Notes                                             |
| ------------------------- | ---------------- | ------------------------------------------------- |
| `DATABASE_URL`            | sync             | Postgres connection string (required to sync).    |
| `TWELVEDATA_API_KEY`      | twelvedata fetch | Required for the Twelve Data pipeline.            |
| `FORCE_REFRESH`           | fetch            | `true` to ignore the cache. Default `false`.      |
| `START_DATE` / `END_DATE` | fetch            | Optional backfill range (`YYYY-MM-DD`, set both). |

## Tests

With the environment from [Running locally](#running-locally) active:

```bash
python -m pytest -m "not integration"        # run the unit suite
python -m pytest -m "not integration" --cov  # with a coverage report
```

Tests run automatically on every push and pull request (`.github/workflows/tests.yml`).

The unit suite is fast and hits no network or database — external calls are
faked. Use `-m "not integration"` to exclude integration explicitly; registering
the marker does not deselect tests automatically. CI uses that explicit filter.
There are currently no tests marked `integration`; a real-Postgres suite is
reserved for once the `prices_snapshots` DDL is versioned.

## Open items

- Version the `prices_snapshots` schema (table + unique constraint + indexes).
- Quantize fetched prices to the DB column scale (avoids spurious daily updates).
- Collapse the near-duplicate yahoo/twelvedata pipelines behind one abstraction.
- Read and update asset amounts through a small local API instead of editing rows in Neon. See the [backlog](docs/backlog.md) (Spanish).

## Agent evaluation

For optional agent evaluations, start with the [offline onboarding check](evals/README.md#first-check). No provider account is required for that step.
