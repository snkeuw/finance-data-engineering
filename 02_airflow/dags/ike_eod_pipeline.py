from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import yfinance as yf
from airflow.decorators import dag, task

from common.market_data import load_portfolio

DATA_ROOT = Path("/opt/airflow/data/eod")


def _extract_field(raw: pd.DataFrame, field: str, ticker: str) -> pd.Series:
    if isinstance(raw.columns, pd.MultiIndex):
        return raw[field][ticker]
    return raw[field]


@dag(
    dag_id="ike_eod_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="0 22 * * 1-5",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["ike", "eod"],
)
def ike_eod_pipeline():
    @task
    def extract_eod_bars(ds: str = None) -> list[dict]:
        portfolio = load_portfolio()
        positions = portfolio["positions"]
        currencies = {p["currency"] for p in positions if p["currency"] != "PLN"}
        fx_tickers = {c: f"{c}PLN=X" for c in currencies}
        all_tickers = [p["ticker"] for p in positions] + list(fx_tickers.values())

        target = pd.Timestamp(ds)
        start = (target - timedelta(days=5)).strftime("%Y-%m-%d")
        end = (target + timedelta(days=1)).strftime("%Y-%m-%d")

        raw = yf.download(
            all_tickers,
            start=start,
            end=end,
            interval="1d",
            progress=False,
            auto_adjust=False,
            threads=False,
        )

        fx_rates: dict[str, float] = {"PLN": 1.0}
        for curr, fx_ticker in fx_tickers.items():
            s = _extract_field(raw, "Close", fx_ticker).dropna()
            s = s[s.index.strftime("%Y-%m-%d") <= ds]
            if s.empty:
                continue
            fx_rates[curr] = float(s.iloc[-1])

        rows: list[dict] = []
        for pos in positions:
            ticker = pos["ticker"]
            curr = pos["currency"]
            if curr not in fx_rates:
                continue
            close_s = _extract_field(raw, "Close", ticker)
            day_mask = close_s.index.strftime("%Y-%m-%d") == ds
            if not day_mask.any():
                continue

            close_val = close_s[day_mask].iloc[0]
            if pd.isna(close_val):
                continue

            open_val = _extract_field(raw, "Open", ticker)[day_mask].iloc[0]
            high_val = _extract_field(raw, "High", ticker)[day_mask].iloc[0]
            low_val = _extract_field(raw, "Low", ticker)[day_mask].iloc[0]
            vol_val = _extract_field(raw, "Volume", ticker)[day_mask].iloc[0]

            fx = fx_rates[curr]
            qty = float(pos["qty"])
            close_f = float(close_val)
            rows.append({
                "trade_date": ds,
                "ticker": ticker,
                "name": pos["name"],
                "currency": curr,
                "qty": qty,
                "open": round(float(open_val), 4),
                "high": round(float(high_val), 4),
                "low": round(float(low_val), 4),
                "close": round(close_f, 4),
                "volume": int(vol_val) if pd.notna(vol_val) else 0,
                "fx_to_pln": round(fx, 4),
                "price_pln": round(close_f * fx, 4),
                "value_pln": round(close_f * fx * qty, 2),
            })

        return rows

    @task.short_circuit
    def check_market_open(rows: list[dict], ds: str = None) -> bool:
        if not rows:
            print(f"No market data for {ds} (holiday/weekend) - skipping downstream tasks.")
            return False
        print(f"Market open on {ds}: found {len(rows)} instruments.")
        return True

    @task
    def validate_eod_data(rows: list[dict]) -> list[dict]:
        if not rows:
            raise ValueError("No EOD rows extracted for this date.")

        for r in rows:
            for key in ("open", "high", "low", "close", "fx_to_pln", "value_pln"):
                val = r[key]
                if val is None or pd.isna(val):
                    raise ValueError(f"Null/NaN value in {r['ticker']}.{key}")
            if r["close"] <= 0 or r["fx_to_pln"] <= 0:
                raise ValueError(f"Non-positive price/FX in {r['ticker']}")
            if r["high"] < r["low"]:
                raise ValueError(f"high < low in {r['ticker']}: {r['high']} < {r['low']}")

        total = sum(r["value_pln"] for r in rows)
        print(f"Validated {len(rows)} rows, total={total:,.2f} PLN")
        return rows

    @task
    def save_eod_parquet(rows: list[dict], ds: str = None) -> str:
        out_dir = DATA_ROOT / f"date={ds}"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / "ike_eod.parquet"
        pd.DataFrame(rows).to_parquet(out_path, index=False)
        print(f"Saved {len(rows)} rows -> {out_path}")
        return str(out_path)

    raw_rows = extract_eod_bars()
    is_open = check_market_open(raw_rows)
    valid_rows = validate_eod_data(raw_rows)
    is_open >> valid_rows
    save_eod_parquet(valid_rows)


ike_eod_pipeline()
