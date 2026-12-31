import argparse
import sys
from pathlib import Path

import pandas as pd
import yfinance as yf

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from common.market_data import load_portfolio

OUT_DIR = ROOT_DIR / "data" / "snowflake_stage"


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare 1Y market prices and portfolio positions Parquet files.")
    parser.add_argument("--portfolio", default=None, help="Optional path to portfolio YAML file")
    args = parser.parse_args()

    portfolio = load_portfolio(Path(args.portfolio) if args.portfolio else None)
    positions = portfolio["positions"]
    currencies = {p["currency"] for p in positions if p["currency"] != "PLN"}
    fx_tickers = {c: f"{c}PLN=X" for c in currencies}
    all_tickers = [p["ticker"] for p in positions] + list(fx_tickers.values())

    raw = yf.download(all_tickers, period="1y", interval="1d", progress=False, auto_adjust=False, threads=False)
    closes = raw["Close"].copy()
    closes.index = pd.to_datetime(closes.index).tz_localize(None).normalize()

    fx_series: dict[str, pd.Series] = {}
    for curr, fx_ticker in fx_tickers.items():
        s = closes[fx_ticker].dropna().sort_index()
        fx_series[curr] = s

    rows = []
    for pos in positions:
        ticker = pos["ticker"]
        curr = pos["currency"]
        s = closes[ticker].dropna().sort_index()
        if curr == "PLN":
            fx_aligned = pd.Series(1.0, index=s.index)
        else:
            fx_aligned = fx_series[curr].reindex(fx_series[curr].index.union(s.index)).sort_index().ffill().bfill().reindex(s.index)

        for dt, close_val, fx_val in zip(s.index, s.values, fx_aligned.values):
            c_f = float(close_val)
            fx_f = float(fx_val)
            rows.append({
                "trade_date": dt.strftime("%Y-%m-%d"),
                "ticker": ticker,
                "currency": curr,
                "close_native": round(c_f, 4),
                "fx_to_pln": round(fx_f, 4),
                "price_pln": round(c_f * fx_f, 4),
            })

    prices_df = pd.DataFrame(rows).sort_values(["trade_date", "ticker"]).reset_index(drop=True)
    pos_df = pd.DataFrame([
        {
            "ticker": p["ticker"],
            "name": p["name"],
            "currency": p["currency"],
            "qty": float(p["qty"]),
            "target_weight_pct": float(p.get("target_weight_pct", 0.0)),
        }
        for p in positions
    ])

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    prices_path = OUT_DIR / "market_prices_1y.parquet"
    pos_path = OUT_DIR / "portfolio_positions.parquet"
    prices_df.to_parquet(prices_path, index=False)
    pos_df.to_parquet(pos_path, index=False)

    print(f"Saved {len(prices_df)} rows -> {prices_path.relative_to(ROOT_DIR)}")
    print(f"Saved {len(pos_df)} rows -> {pos_path.relative_to(ROOT_DIR)}")
    print(f"Date range: {prices_df['trade_date'].min()} .. {prices_df['trade_date'].max()}")
    print(f"Any NaN in prices? {bool(prices_df.isna().any().any())}\n")

    summary = (
        prices_df.groupby(["ticker", "currency"])
        .agg(
            trading_days=("trade_date", "count"),
            first_date=("trade_date", "min"),
            last_date=("trade_date", "max"),
            last_price_pln=("price_pln", "last"),
        )
        .reset_index()
    )
    print(summary.to_string(index=False))
    print("\nLast 5 rows:")
    print(prices_df.tail(5).to_string(index=False))


if __name__ == "__main__":
    main()
