# AlgoTest — XAUUSD research pipeline & backtests

A lakehouse project for XAUUSD (gold) strategy research on Databricks: market data lands in a Unity Catalog **bronze → silver → gold** pipeline, and intraday strategies are backtested in notebooks on top of the gold indicator tables.

## Structure

```
AlgoTest/
├── ingestion/          # CSV → bronze loading (Dukascopy tick-bar CSVs)
├── transformations/    # Spark Declarative Pipeline SQL: silver + gold layers
└── backtests/          # Strategy backtests + AI/BI dashboards
```

## Data pipeline (`transformations/`)

Raw Dukascopy m5 ask CSVs are ingested into `workspace.market_data.xauusd_m5_bronze` (append-only, with an `ingested_at` audit column), then a Spark Declarative Pipeline builds:

| Layer | Table | Contents |
| --- | --- | --- |
| silver (m5) | `xauusd_m5_silver` | deduplicated, validated m5 bars with UTC session tags (asia / london / overlap / new_york / late) |
| silver (h1, d1) | `xauusd_h1_silver`, `xauusd_d1_silver` | hourly and daily OHLCV rollups |
| gold (m5, h1) | `xauusd_m5_gold`, `xauusd_h1_gold` | backtest-ready indicators: SMA 20/50/200, daily-anchored VWAP, ATR(14), RSI(14), Bollinger Bands, and MA 20/50 cross flags |

Notes: `spread` columns are in Dukascopy **points** (1 point = 0.001 USD). RSI/ATR use simple (Cutler) smoothing, not Wilder's recursion — see file headers.

## Backtest (`backtests/`)

**MA 20/50 crossover, long-only, on h1 gold** (`ma_20_50_cross_up-down`):

* Signal on bar close, fill at the next bar's open
* Half-spread cost per fill; starting equity 10,000, 1 oz position
* Period 2025-07 → 2026-11, 93 trades

| Metric | Strategy | Buy & hold |
| --- | --- | --- |
| Total return (net) | **+22.1%** | +6.9% |
| CAGR | 15.3% | — |
| Max drawdown | -19.2% | — |
| Win rate | 35.5% | — |
| Profit factor | 1.37 | — |

Results tables (`xauusd_ma2050_equity`, `xauusd_ma2050_trades`) feed the **XAUUSD MA 20-50 Cross Backtest** AI/BI dashboard (KPIs, equity vs buy & hold, drawdown, monthly returns, trade log). Re-running the notebook's last cell refreshes them.

## Reproducing

1. Run the ingestion notebook to load CSVs into bronze (re-runs re-append; silver deduplicates).
2. Run the Spark Declarative Pipeline from `transformations/` (targets `workspace.market_data`).
3. Run the backtest notebook top to bottom (needs a `%pip install plotly` first — included), then its final "Save results to UC" cell to refresh the dashboard tables.
