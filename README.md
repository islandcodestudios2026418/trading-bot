# trading-bot

An asyncio crypto market-microstructure bot: market making, cross-exchange and Polymarket arbitrage, and funding-rate monitoring, run as supervised tasks in one process with a small web dashboard and Telegram alerts.

> **Status: research and paper trading.** No performance figures are published here, because none have been verified on untouched out-of-sample data with fees and slippage. Do not run it with real funds on the strength of this README.

## What runs

`main.py` starts each strategy as an isolated task that restarts itself after a crash:

| Task | Module | Mode |
|---|---|---|
| Polymarket arbitrage monitor and dashboard | `arb_monitor.py`, `polymarket_exec.py` | Monitor by default; execution only with `POLY_EXEC_ENABLED=1` |
| Binance multi-pair market maker | `binance_paper.py` | Paper only |
| OKX spot market maker (WebSocket requoting) | `okx_mm.py`, `okx_client.py` | Demo account by default (`OKX_SIMULATED=1`) |
| Binance to OKX convergence trades | `cross_arb.py` | Demo by default |
| Funding-rate monitor | `funding_monitor.py`, `funding_rv.py` | Auto-execution off by default |
| Tick and L2 book recorder for backtests | `tick_recorder.py`, `l2_book.py` | Off by default (`RECORD_TICKS=0`) |

## Signals and risk modules

- **Order flow:** order-flow imbalance, book imbalance, 5-tick direction classifier (`flow_predict.py`, online logistic regression in pure Python).
- **Regime:** variance ratio and Hurst exponent, plus an online ensemble classifier (`regime.py`, `regime_ml.py`), volatility clustering (`vol_cluster.py`).
- **Market-integrity filters:** layering, spoofing and momentum-ignition detection that pulls quotes (`anti_gaming.py`).
- **Risk:** per-pair position caps, daily loss limit, circuit breaker, portfolio VaR gating, position reconciliation (`risk_manager.py`, `portfolio_risk.py`).
- **Accounting:** fee model with maker rebates, fill analytics, signal attribution, trade journal, persisted PnL (`fee_model.py`, `fill_analytics.py`, `signal_attrib.py`, `trade_journal.py`, `pnl_store.py`).

`backtest.py` replays recorded tick files through the regime and order-flow signals with the fee model and reports PnL, Sharpe and drawdown.

## Run

```bash
cp .env.example .env        # every real-money switch is off by default
pip install -r requirements.txt
python main.py              # dashboard on http://localhost:8080
```

Or with Docker: `docker build -t trading-bot . && docker run --env-file .env -p 8080:8080 trading-bot`.

## Known gaps

- No automated tests yet; the modules are only exercised by running the bot.
- Flat module layout (30 files in the repo root).
- The backtester only covers the regime and order-flow signals, not the arbitrage strategies.

## License

MIT
