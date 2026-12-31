import argparse
import datetime as dt
import io
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent
LOCAL_PORTFOLIO = ROOT_DIR / "portfolio.yaml"
TX_TBL = "workspace.default.ike_transactions"
DEPOSIT_TBL = "workspace.default.gold_ike_deposit_plan"


def sql_escape(value: str) -> str:
    return value.replace("'", "''")


def run_sql(w: WorkspaceClient, wh_id: str, statement: str, max_wait_s: int = 180) -> list[list[str | None]]:
    resp = w.statement_execution.execute_statement(
        warehouse_id=wh_id,
        statement=statement,
        wait_timeout="50s",
    )
    deadline = time.monotonic() + max_wait_s
    while resp.status and resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() >= deadline:
            raise TimeoutError(f"SQL statement timed out after {max_wait_s}s: {statement[:120]}")
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)

    state = resp.status.state if resp.status else None
    if state != StatementState.SUCCEEDED:
        err_msg = resp.status.error.message if (resp.status and resp.status.error) else str(state)
        raise RuntimeError(f"SQL execution failed ({state}): {err_msg}")

    if resp.result and resp.result.data_array is not None:
        return resp.result.data_array
    return []


def parse_override_qty(raw: str, positions_by_ticker: dict[str, dict]) -> list[tuple[str, float]]:
    parsed: list[tuple[str, float]] = []
    seen: set[str] = set()
    for part in raw.split(","):
        item = part.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"Invalid override entry '{item}'. Expected format: TICKER=QTY")
        ticker_raw, qty_raw = item.split("=", 1)
        ticker = ticker_raw.strip()
        if ticker not in positions_by_ticker:
            known = ", ".join(sorted(positions_by_ticker))
            raise ValueError(f"Unknown ticker '{ticker}'. Known tickers: {known}")
        if ticker in seen:
            raise ValueError(f"Duplicate ticker '{ticker}' in --override-qty")
        qty = float(qty_raw.strip())
        if qty <= 0:
            raise ValueError(f"Quantity for '{ticker}' must be > 0, got {qty}")
        seen.add(ticker)
        parsed.append((ticker, qty))
    if not parsed:
        raise ValueError("--override-qty did not contain any valid TICKER=QTY pairs.")
    return parsed


def print_table(title: str, headers: list[str], rows: list[list[str]]) -> None:
    print(f"\n=== {title} ===")
    if not rows:
        print("(empty)")
        return
    widths = [max(len(h), max(len(r[i]) for r in rows)) for i, h in enumerate(headers)]
    print(" | ".join(h.ljust(widths[i]) for i, h in enumerate(headers)))
    print("-+-".join("-" * w for w in widths))
    for r in rows:
        print(" | ".join(r[i].ljust(widths[i]) for i in range(len(headers))))


def send_discord_confirmation(tx_rows: list[dict], plan_id: str, tx_date: str, note: str) -> None:
    webhook_url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
    if not webhook_url:
        print("\n[DISCORD SKIPPED — brak DISCORD_WEBHOOK_URL w .env]")
        return

    name_w = max((len(r["name"]) for r in tx_rows), default=12)
    lines = [
        f"{r['name']:<{name_w}}  +{r['qty_delta']:.4f} szt  (razem: {r['new_qty']:.4f} szt)  ~{r['amount_pln']:>7.2f} PLN"
        for r in tx_rows
    ]
    total_pln = sum(r["amount_pln"] for r in tx_rows)
    desc = "```\n" + "\n".join(lines) + "\n```"
    desc += f"\nŁącznie (szac.): **{total_pln:,.2f} PLN**"
    if note:
        desc += f"\nNotatka: `{note}`"

    payload = {
        "embeds": [
            {
                "title": f"IKE: Wpłata zaksięgowana | {tx_date}",
                "description": desc,
                "color": 0x2E86AB,
                "footer": {"text": f"Plan: {plan_id} | Tabela: {TX_TBL}"},
            }
        ]
    }
    resp = requests.post(webhook_url, json=payload, timeout=15)
    resp.raise_for_status()
    print(f"\n[DISCORD SENT] HTTP {resp.status_code}")


def main() -> int:
    load_dotenv(ROOT_DIR / ".env")
    parser = argparse.ArgumentParser(description="Confirm an IKE deposit into Delta ledger and update portfolio.yaml.")
    parser.add_argument("--cloud", action="store_true", help="Read/write portfolio.yaml only via Databricks Volume")
    parser.add_argument("--override-qty", type=str, default="", help="Exact XTB shares, e.g. 'EUNL.DE=0.6102, PPFB.DE=0.39'")
    parser.add_argument("--note", type=str, default="", help="Optional note stored in ike_transactions")
    parser.add_argument("--tx-date", type=str, default="", help="Transaction date YYYY-MM-DD (default: today Warsaw)")
    parser.add_argument("--dry-run", action="store_true", help="Preview changes without writing anything")
    parser.add_argument("--no-refresh", action="store_true", help="Skip re-running refresh_ike.py after booking")
    args = parser.parse_args()

    host = os.getenv("DATABRICKS_HOST", "").strip().rstrip("/")
    if host and not host.startswith(("http://", "https://")):
        host = f"https://{host}"
    token = os.getenv("DATABRICKS_TOKEN", "").strip()
    catalog = os.getenv("DATABRICKS_CATALOG", "workspace").strip() or "workspace"
    schema = os.getenv("DATABRICKS_SCHEMA", "default").strip() or "default"
    volume = os.getenv("DATABRICKS_VOLUME", "raw_ike").strip() or "raw_ike"

    if not host or not token:
        print("ERROR: DATABRICKS_HOST or DATABRICKS_TOKEN missing in .env")
        return 1

    tx_date = args.tx_date.strip() or dt.datetime.now(ZoneInfo("Europe/Warsaw")).date().isoformat()
    dt.date.fromisoformat(tx_date)
    note = args.note.strip()

    w = WorkspaceClient(host=host, token=token)
    whs = list(w.warehouses.list())
    if not whs:
        raise RuntimeError("No SQL Warehouse found in Databricks workspace.")
    wh_id = whs[0].id

    remote_portfolio = f"/Volumes/{catalog}/{schema}/{volume}/config/portfolio.yaml"
    if args.cloud:
        raw_bytes = w.files.download(file_path=remote_portfolio).contents.read()
        cfg = yaml.safe_load(raw_bytes.decode("utf-8"))
        print(f"[CLOUD] Loaded portfolio config from {remote_portfolio}")
    else:
        cfg = yaml.safe_load(LOCAL_PORTFOLIO.read_text(encoding="utf-8"))
        print(f"[LOCAL] Loaded portfolio config from {LOCAL_PORTFOLIO}")

    positions_by_ticker = {p["ticker"]: p for p in cfg.get("positions", [])}

    plan_rows = run_sql(
        w,
        wh_id,
        f"SELECT plan_id, ticker, name, latest_price_pln, buy_pln, est_qty_to_buy FROM {DEPOSIT_TBL}",
    )
    price_by_ticker: dict[str, float] = {}
    for row in plan_rows:
        tkr = str(row[1])
        price_by_ticker[tkr] = float(row[3]) if row[3] is not None else 0.0

    tx_rows: list[dict] = []
    override_raw = args.override_qty.strip()

    if override_raw:
        overrides = parse_override_qty(override_raw, positions_by_ticker)
        source = "manual_override"
        utc_hhmmss = dt.datetime.now(dt.timezone.utc).strftime("%H%M%S")
        plan_id = f"manual_{tx_date}_{utc_hhmmss}"
        for ticker, qty_delta in overrides:
            pos = positions_by_ticker[ticker]
            old_qty = float(pos["qty"])
            price_pln = price_by_ticker.get(ticker, 0.0)
            amount_pln = round(qty_delta * price_pln, 2)
            tx_rows.append(
                {
                    "tx_id": str(uuid.uuid4()),
                    "plan_id": plan_id,
                    "tx_date": tx_date,
                    "ticker": ticker,
                    "name": pos["name"],
                    "old_qty": old_qty,
                    "qty_delta": qty_delta,
                    "new_qty": round(old_qty + qty_delta, 6),
                    "price_pln": price_pln,
                    "amount_pln": amount_pln,
                    "source": source,
                    "note": note,
                }
            )
    else:
        source = "deposit_plan"
        active_plan = [r for r in plan_rows if (float(r[5] or 0) > 0 and float(r[4] or 0) > 0)]
        if not active_plan:
            print(f"ERROR: No positive buy entries found in {DEPOSIT_TBL}.")
            return 1
        plan_id = str(active_plan[0][0])

        # Idempotency guard: prevent double-booking the same plan_id
        cnt_rows = run_sql(
            w,
            wh_id,
            f"SELECT COUNT(*) FROM {TX_TBL} WHERE plan_id = '{sql_escape(plan_id)}'",
        )
        existing_cnt = int(cnt_rows[0][0]) if (cnt_rows and cnt_rows[0][0] is not None) else 0
        if existing_cnt > 0:
            print(
                f"ERROR: Plan '{plan_id}' was already booked in {TX_TBL} ({existing_cnt} row(s)). "
                "Wait for a new deposit plan or pass --override-qty."
            )
            return 1

        for r in active_plan:
            ticker = str(r[1])
            if ticker not in positions_by_ticker:
                print(f"ERROR: Ticker '{ticker}' from {DEPOSIT_TBL} not found in portfolio.yaml.")
                return 1
            pos = positions_by_ticker[ticker]
            old_qty = float(pos["qty"])
            qty_delta = float(r[5])
            price_pln = float(r[3]) if r[3] is not None else 0.0
            amount_pln = float(r[4]) if r[4] is not None else round(qty_delta * price_pln, 2)
            tx_rows.append(
                {
                    "tx_id": str(uuid.uuid4()),
                    "plan_id": plan_id,
                    "tx_date": tx_date,
                    "ticker": ticker,
                    "name": pos["name"],
                    "old_qty": old_qty,
                    "qty_delta": qty_delta,
                    "new_qty": round(old_qty + qty_delta, 6),
                    "price_pln": price_pln,
                    "amount_pln": amount_pln,
                    "source": source,
                    "note": note,
                }
            )

    print(f"\nPlan ID: {plan_id} | Source: {source} | Date: {tx_date}")
    if note:
        print(f"Note: {note}")
    table_rows = [
        [
            r["ticker"],
            r["name"],
            f"{r['old_qty']:.4f}",
            f"+{r['qty_delta']:.4f}",
            f"{r['new_qty']:.4f}",
            f"{r['amount_pln']:.2f}",
        ]
        for r in tx_rows
    ]
    print_table("BEFORE -> AFTER (portfolio.yaml)", ["Ticker", "Name", "Old Qty", "+Delta", "New Qty", "Est. PLN"], table_rows)
    total_pln = sum(r["amount_pln"] for r in tx_rows)
    print(f"Total estimated PLN: {total_pln:.2f}")

    if args.dry_run:
        print("\n[DRY RUN] Zero changes written to Delta, Volume, or Discord.")
        return 0

    run_sql(
        w,
        wh_id,
        f"""
        CREATE TABLE IF NOT EXISTS {TX_TBL} (
          tx_id STRING,
          plan_id STRING,
          tx_date DATE,
          confirmed_at TIMESTAMP,
          ticker STRING,
          name STRING,
          qty_delta DOUBLE,
          price_pln DOUBLE,
          amount_pln DOUBLE,
          source STRING,
          note STRING
        )
        USING DELTA
        """,
    )

    values_sql = ",\n".join(
        "("
        f"'{sql_escape(r['tx_id'])}', "
        f"'{sql_escape(r['plan_id'])}', "
        f"DATE '{sql_escape(r['tx_date'])}', "
        "CURRENT_TIMESTAMP(), "
        f"'{sql_escape(r['ticker'])}', "
        f"'{sql_escape(r['name'])}', "
        f"{r['qty_delta']}, "
        f"{r['price_pln']}, "
        f"{r['amount_pln']}, "
        f"'{sql_escape(r['source'])}', "
        f"'{sql_escape(r['note'])}'"
        ")"
        for r in tx_rows
    )
    run_sql(
        w,
        wh_id,
        f"""
        INSERT INTO {TX_TBL} (
          tx_id, plan_id, tx_date, confirmed_at, ticker, name,
          qty_delta, price_pln, amount_pln, source, note
        )
        VALUES
        {values_sql}
        """,
    )
    print(f"\n[DELTA INSERTED] {len(tx_rows)} row(s) -> {TX_TBL} (plan_id={plan_id})")

    delta_by_ticker = {r["ticker"]: r["qty_delta"] for r in tx_rows}
    for pos in cfg["positions"]:
        if pos["ticker"] in delta_by_ticker:
            pos["qty"] = round(float(pos["qty"]) + delta_by_ticker[pos["ticker"]], 6)

    updated_yaml = yaml.safe_dump(cfg, sort_keys=False, allow_unicode=True)
    w.files.upload(file_path=remote_portfolio, contents=io.BytesIO(updated_yaml.encode("utf-8")), overwrite=True)
    print(f"[VOLUME UPDATED] {remote_portfolio}")

    if not args.cloud and LOCAL_PORTFOLIO.exists():
        LOCAL_PORTFOLIO.write_text(updated_yaml, encoding="utf-8")
        print(f"[LOCAL UPDATED] {LOCAL_PORTFOLIO}")

    if not args.no_refresh:
        print("\n[REFRESH] Re-running refresh_ike.py --cloud (silent)...")
        subprocess.run([sys.executable, str(ROOT_DIR / "refresh_ike.py"), "--cloud"], check=True)

    send_discord_confirmation(tx_rows, plan_id, tx_date, note)
    return 0


if __name__ == "__main__":
    sys.exit(main())
