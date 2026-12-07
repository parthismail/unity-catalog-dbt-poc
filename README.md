# Unity Catalog + dbt — Medallion Architecture POC

A proof of concept that applies the **Bronze → Silver → Gold medallion pattern** on **Databricks Unity Catalog**, with **dbt** as the transformation layer and **Delta Lake** as the storage format.

The same pattern is applied to two unrelated domains to show it generalises:

1. **Personal investments** — raw Schwab and Robinhood transaction exports, unified into one governed model
2. **Cricket analytics** — CCL Dallas match results, parsed into team performance metrics

## Architecture

```mermaid
flowchart LR
    A[Schwab CSV exports] --> B[(Bronze<br/>bronze_stock_transactions)]
    C[Robinhood CSV exports] --> B
    D[Match results] --> E[(Bronze<br/>bronze_match_results)]
    B --> F[Silver<br/>silver_unified_trades]
    E --> G[Silver<br/>silver_match_analysis]
    F --> H[dim_accounts]
    F --> I[Gold<br/>gold_ticker_summary]
    F --> J[Gold<br/>gold_monthly_activity]
    G --> K[Gold<br/>gold_team_performance]
```

Bronze tables live in the Unity Catalog catalog `dbw_unity_learning`, schema `bronze_schema`. All dbt models are materialised as Delta tables.

## Models

### Silver — clean, conform, unify

| Model | What it does |
|---|---|
| `silver_unified_trades` | Unifies Schwab + Robinhood rows into one schema. Infers `source_broker` and `account_name` from the source **filename metadata**, cleans currency strings (`$`, commas, parentheses) into doubles, and rebuilds dates safely (see below) |
| `silver_match_analysis` | Parses free-text match results into a structured `winning_team` and `win_type` (Batting First Win / Chasing Win / Abandoned), league matches only |

### Dimension & Gold — analytics-ready

| Model | What it does |
|---|---|
| `dim_accounts` | Distinct accounts with an `md5(account_name)` surrogate key and first-seen timestamp |
| `gold_ticker_summary` | Per ticker / broker / account: trade counts, first & last trade dates, net cash flow split into cash invested vs. cash returned |
| `gold_monthly_activity` | Monthly activity by broker: unique tickers, transaction count, net cash flow |
| `gold_team_performance` | Per team: matches, wins/losses, win %, and wins split by batting first vs. chasing — built by unioning each match from both teams' perspective |

## Techniques worth noticing

- **Crash-proof date parsing** — dates are reconstructed with string functions only (`split`, `lpad`, `concat_ws`) and validated with `try_cast`, so a malformed row is filtered out instead of failing the whole run
- **Filename as metadata** — broker and account identity are extracted from the landed filename (`sch_…` → Schwab, `r_…` → Robinhood) rather than assumed from content
- **Text-to-structure parsing** — cricket result strings in two formats (`"… won by …"` and `"Winner: …"`) are normalised with conditional `split` logic
- **Surrogate keys** — deterministic `md5()` keys for the account dimension

## Prerequisites

- A Databricks workspace with Unity Catalog enabled
- The Bronze tables loaded into `dbw_unity_learning.bronze_schema`
- dbt with the Databricks adapter:

```bash
pip install dbt-databricks
```

Example `profiles.yml`:

```yaml
my_unity_poc:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: dbw_unity_learning
      schema: silver_schema
      host: "<your-workspace-host>"
      http_path: "<your-sql-warehouse-http-path>"
      token: "<your-token>"   # use an environment variable in real projects
```

## Run it

```bash
dbt run
dbt test
```

## Roadmap / known improvements

This started as a learning POC; the production-hardening steps are deliberate next work:

- [ ] Move models into the standard `models/` directory layout (they currently sit at the repo root, while `dbt_project.yml` points at `models/`) and rename the project from the starter name `my_unity_poc`
- [ ] Replace hard-coded Bronze references with dbt `sources:` declarations
- [ ] Add `schema.yml` with column descriptions and tests (`unique` + `not_null` on `dim_accounts.account_id`, `not_null` on Silver keys)
- [ ] Apply the `gold` schema config consistently across all Gold models
- [ ] Add GitHub Actions CI to run `dbt build` on pull requests

## Tech

Databricks · Unity Catalog · Delta Lake · dbt · Spark SQL
