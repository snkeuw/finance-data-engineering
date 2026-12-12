from pathlib import Path
import pandas as pd
import yaml
import yfinance as yf

ROOT_DIR = Path(__file__).resolve().parent.parent


def load_portfolio(path: Path | None = None) -> dict:
    """Load portfolio configuration from YAML, falling back to the example template."""
    target = path or (ROOT_DIR / "portfolio.yaml")
    if not target.exists():
        target = ROOT_DIR / "portfolio.example.yaml"
    with target.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def _extract_series(raw: pd.DataFrame, field: str, ticker: str) -> pd.Series:
    if isinstance(raw.columns, pd.MultiIndex):
        return raw[field][ticker].dropna()
    return raw[field].dropna()


def fetch_latest_snapshot(portfolio: dict) -> tuple[pd.DataFrame, dict[str, float]]:
    """Fetch latest daily closes and FX rates, returning valued positions in PLN."""
    positions = portfolio["positions"]
    currencies = {p["currency"] for p in positions if p["currency"] != "PLN"}
    fx_tickers = {c: f"{c}PLN=X" for c in currencies}
    all_tickers = [p["ticker"] for p in positions] + list(fx_tickers.values())

    raw = yf.download(all_tickers, period="5d", interval="1d", progress=False, auto_adjust=False, threads=False)

    fx_rates: dict[str, float] = {"PLN": 1.0}
    for curr, fx_ticker in fx_tickers.items():
        fx_rates[curr] = float(_extract_series(raw, "Close", fx_ticker).iloc[-1])

    rows = []
    for pos in positions:
        price_native = float(_extract_series(raw, "Close", pos["ticker"]).iloc[-1])
        fx_to_pln = fx_rates[pos["currency"]]
        price_pln = price_native * fx_to_pln
        value_pln = price_pln * float(pos["qty"])
        rows.append({
            "ticker": pos["ticker"],
            "name": pos["name"],
            "qty": float(pos["qty"]),
            "currency": pos["currency"],
            "price_native": price_native,
            "fx_to_pln": fx_to_pln,
            "price_pln": price_pln,
            "value_pln": value_pln,
        })

    df = pd.DataFrame(rows)
    total_pln = df["value_pln"].sum()
    df["weight_pct"] = (df["value_pln"] / total_pln) * 100.0
    return df.sort_values("value_pln", ascending=False).reset_index(drop=True), fx_rates


def fetch_intraday_bars(portfolio: dict, period: str = "5d", interval: str = "5m") -> pd.DataFrame:
    """Fetch intraday OHLCV bars in long format for streaming replay."""
    positions = portfolio["positions"]
    curr_map = {p["ticker"]: p["currency"] for p in positions}
    tickers = list(curr_map.keys())
    raw = yf.download(tickers, period=period, interval=interval, progress=False, auto_adjust=False, threads=False)

    frames = []
    for ticker in tickers:
        sub = pd.DataFrame({
            "open": raw["Open"][ticker],
            "high": raw["High"][ticker],
            "low": raw["Low"][ticker],
            "close": raw["Close"][ticker],
            "volume": raw["Volume"][ticker],
        }).dropna(subset=["close"])
        sub = sub.reset_index().rename(columns={sub.index.name or "Datetime": "timestamp", "index": "timestamp"})
        sub.columns = ["timestamp", "open", "high", "low", "close", "volume"]
        sub["ticker"] = ticker
        sub["currency"] = curr_map[ticker]
        frames.append(sub[["timestamp", "ticker", "currency", "open", "high", "low", "close", "volume"]])

    return pd.concat(frames, ignore_index=True).sort_values(["timestamp", "ticker"]).reset_index(drop=True)


if __name__ == "__main__":
    portfolio = load_portfolio()
    snapshot_df, fx = fetch_latest_snapshot(portfolio)
    print(f"FX rates -> EUR/PLN: {fx.get('EUR', 0):.4f} | USD/PLN: {fx.get('USD', 0):.4f}\n")
    print(snapshot_df.to_string(index=False, float_format=lambda x: f"{x:,.4f}" if abs(x) < 10 else f"{x:,.2f}"))
    print(f"\nTotal IKE value: {snapshot_df['value_pln'].sum():,.2f} PLN")

    intraday_df = fetch_intraday_bars(portfolio, period="1d", interval="5m")
    print(f"\nIntraday 5m bars fetched (1d): {len(intraday_df)} rows across {intraday_df['ticker'].nunique()} tickers")
