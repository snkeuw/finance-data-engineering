import argparse
import base64
import datetime as dt
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import VolumeType
from databricks.sdk.service.dashboards import Dashboard
from databricks.sdk.service.jobs import NotebookTask, Source, Task
from databricks.sdk.service.workspace import ImportFormat, Language
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent
STAGE_DIR = ROOT_DIR / "data" / "snowflake_stage"
NOTEBOOK_LOCAL = ROOT_DIR / "03_azure_databricks" / "notebooks" / "04_ike_1y_risk.py"
LOCAL_PORTFOLIO = ROOT_DIR / "portfolio.yaml"

JOB_NAME = "ike-1y-risk-refresh"
DASHBOARD_NAME = "IKE Portfolio Risk & Rebalancing"


def ensure_volume(w: WorkspaceClient, catalog: str, schema: str, volume: str) -> None:
    existing = {v.name for v in w.volumes.list(catalog_name=catalog, schema_name=schema)}
    if volume not in existing:
        w.volumes.create(
            catalog_name=catalog,
            schema_name=schema,
            name=volume,
            volume_type=VolumeType.MANAGED,
        )


def is_deposit_day() -> bool:
    today = dt.datetime.now(ZoneInfo("Europe/Warsaw")).date()
    if today.day in (1, 15):
        return True
    # Catch up on Monday if the 1st or 15th fell on Saturday/Sunday
    if today.weekday() == 0 and today.day in (2, 3, 16, 17):
        return True
    return False


def build_dashboard_spec() -> dict:
    return {
        "datasets": [
            {
                "name": "ds_summary",
                "displayName": "Risk Summary",
                "query": "SELECT * FROM workspace.default.gold_ike_risk_summary",
            },
            {
                "name": "ds_assets",
                "displayName": "Assets & Rebalancing",
                "query": "SELECT * FROM workspace.default.gold_ike_risk_assets ORDER BY risk_contrib_pct DESC",
            },
            {
                "name": "ds_curve",
                "displayName": "Equity Curve (1Y)",
                "query": "SELECT * FROM workspace.default.gold_ike_equity_curve ORDER BY trade_date",
            },
            {
                "name": "ds_deposit",
                "displayName": "Deposit Plan",
                "query": "SELECT * FROM workspace.default.gold_ike_deposit_plan ORDER BY buy_pln DESC",
            },
        ],
        "pages": [
            {
                "name": "ike_overview",
                "displayName": "IKE Risk & Rebalancing",
                "layout": [
                    {
                        "widget": {
                            "name": "kpi_value",
                            "queries": [{"name": "main_query", "query": {"datasetName": "ds_summary", "fields": [{"name": "latest_value_pln", "expression": "`latest_value_pln`"}], "disaggregated": True}}],
                            "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": "latest_value_pln", "displayName": "IKE Value (PLN)"}}, "frame": {"showTitle": True, "title": "IKE Value (PLN)"}},
                        },
                        "position": {"x": 0, "y": 0, "width": 2, "height": 3},
                    },
                    {
                        "widget": {
                            "name": "kpi_var95",
                            "queries": [{"name": "main_query", "query": {"datasetName": "ds_summary", "fields": [{"name": "var_95_1d_pln", "expression": "`var_95_1d_pln`"}], "disaggregated": True}}],
                            "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": "var_95_1d_pln", "displayName": "VaR 95% 1D (PLN)"}}, "frame": {"showTitle": True, "title": "VaR 95% 1D (PLN)"}},
                        },
                        "position": {"x": 2, "y": 0, "width": 2, "height": 3},
                    },
                    {
                        "widget": {
                            "name": "kpi_cvar95",
                            "queries": [{"name": "main_query", "query": {"datasetName": "ds_summary", "fields": [{"name": "cvar_95_1d_pln", "expression": "`cvar_95_1d_pln`"}], "disaggregated": True}}],
                            "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": "cvar_95_1d_pln", "displayName": "CVaR 95% 1D (PLN)"}}, "frame": {"showTitle": True, "title": "CVaR 95% 1D (PLN)"}},
                        },
                        "position": {"x": 4, "y": 0, "width": 1, "height": 3},
                    },
                    {
                        "widget": {
                            "name": "kpi_mdd",
                            "queries": [{"name": "main_query", "query": {"datasetName": "ds_summary", "fields": [{"name": "max_drawdown_pct", "expression": "`max_drawdown_pct`"}], "disaggregated": True}}],
                            "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": "max_drawdown_pct", "displayName": "Max Drawdown (%)"}}, "frame": {"showTitle": True, "title": "Max Drawdown (%)"}},
                        },
                        "position": {"x": 5, "y": 0, "width": 1, "height": 3},
                    },
                    {
                        "widget": {
                            "name": "equity_curve",
                            "queries": [{"name": "main_query", "query": {"datasetName": "ds_curve", "fields": [{"name": "trade_date", "expression": "`trade_date`"}, {"name": "total_value_pln", "expression": "`total_value_pln`"}], "disaggregated": True}}],
                            "spec": {
                                "version": 3,
                                "widgetType": "line",
                                "encodings": {
                                    "x": {"fieldName": "trade_date", "scale": {"type": "temporal"}, "displayName": "Date"},
                                    "y": {"fieldName": "total_value_pln", "scale": {"type": "quantitative"}, "displayName": "Value (PLN)"},
                                },
                                "frame": {"showTitle": True, "title": "Portfolio Value (1Y, Current Holdings, PLN)"},
                            },
                        },
                        "position": {"x": 0, "y": 3, "width": 6, "height": 5},
                    },
                    {
                        "widget": {
                            "name": "bar_weight",
                            "queries": [{"name": "main_query", "query": {"datasetName": "ds_assets", "fields": [{"name": "ticker", "expression": "`ticker`"}, {"name": "weight_pct", "expression": "`weight_pct`"}], "disaggregated": True}}],
                            "spec": {
                                "version": 3,
                                "widgetType": "bar",
                                "encodings": {
                                    "x": {"fieldName": "ticker", "scale": {"type": "categorical"}, "displayName": "Ticker"},
                                    "y": {"fieldName": "weight_pct", "scale": {"type": "quantitative"}, "displayName": "Weight (%)"},
                                },
                                "frame": {"showTitle": True, "title": "Capital Weight (%)"},
                            },
                        },
                        "position": {"x": 0, "y": 8, "width": 3, "height": 5},
                    },
                    {
                        "widget": {
                            "name": "bar_risk",
                            "queries": [{"name": "main_query", "query": {"datasetName": "ds_assets", "fields": [{"name": "ticker", "expression": "`ticker`"}, {"name": "risk_contrib_pct", "expression": "`risk_contrib_pct`"}], "disaggregated": True}}],
                            "spec": {
                                "version": 3,
                                "widgetType": "bar",
                                "encodings": {
                                    "x": {"fieldName": "ticker", "scale": {"type": "categorical"}, "displayName": "Ticker"},
                                    "y": {"fieldName": "risk_contrib_pct", "scale": {"type": "quantitative"}, "displayName": "Risk Contrib (%)"},
                                },
                                "frame": {"showTitle": True, "title": "Risk Contribution (%)"},
                            },
                        },
                        "position": {"x": 3, "y": 8, "width": 3, "height": 5},
                    },
                    {
                        "widget": {
                            "name": "tbl_rebalance",
                            "queries": [{"name": "main_query", "query": {"datasetName": "ds_assets", "fields": [
                                {"name": "ticker", "expression": "`ticker`"},
                                {"name": "latest_value_pln", "expression": "`latest_value_pln`"},
                                {"name": "weight_pct", "expression": "`weight_pct`"},
                                {"name": "target_weight_pct", "expression": "`target_weight_pct`"},
                                {"name": "diff_vs_target_pct", "expression": "`diff_vs_target_pct`"},
                                {"name": "rebalance_gap_pln", "expression": "`rebalance_gap_pln`"},
                                {"name": "risk_contrib_pct", "expression": "`risk_contrib_pct`"},
                                {"name": "pln_vol_pct", "expression": "`pln_vol_pct`"},
                                {"name": "asset_max_dd_pct", "expression": "`asset_max_dd_pct`"},
                            ], "disaggregated": True}}],
                            "spec": {
                                "version": 2,
                                "widgetType": "table",
                                "encodings": {"columns": [
                                    {"fieldName": "ticker", "displayName": "Ticker"},
                                    {"fieldName": "latest_value_pln", "displayName": "Value (PLN)"},
                                    {"fieldName": "weight_pct", "displayName": "Current %"},
                                    {"fieldName": "target_weight_pct", "displayName": "Target %"},
                                    {"fieldName": "diff_vs_target_pct", "displayName": "Diff %"},
                                    {"fieldName": "rebalance_gap_pln", "displayName": "Gap (PLN) +buy"},
                                    {"fieldName": "risk_contrib_pct", "displayName": "Risk %"},
                                    {"fieldName": "pln_vol_pct", "displayName": "Vol %"},
                                    {"fieldName": "asset_max_dd_pct", "displayName": "Max DD %"},
                                ]},
                                "frame": {"showTitle": True, "title": "Rebalancing & Risk Breakdown (positive Gap = underweight)"},
                            },
                        },
                        "position": {"x": 0, "y": 13, "width": 6, "height": 5},
                    },
                    {
                        "widget": {
                            "name": "tbl_deposit",
                            "queries": [{"name": "main_query", "query": {"datasetName": "ds_deposit", "fields": [
                                {"name": "deposit_pln", "expression": "`deposit_pln`"},
                                {"name": "ticker", "expression": "`ticker`"},
                                {"name": "latest_price_pln", "expression": "`latest_price_pln`"},
                                {"name": "current_weight_pct", "expression": "`current_weight_pct`"},
                                {"name": "target_weight_pct", "expression": "`target_weight_pct`"},
                                {"name": "buy_pln", "expression": "`buy_pln`"},
                                {"name": "est_qty_to_buy", "expression": "`est_qty_to_buy`"},
                                {"name": "new_weight_pct", "expression": "`new_weight_pct`"},
                            ], "disaggregated": True}}],
                            "spec": {
                                "version": 2,
                                "widgetType": "table",
                                "encodings": {"columns": [
                                    {"fieldName": "ticker", "displayName": "Ticker"},
                                    {"fieldName": "deposit_pln", "displayName": "Deposit (PLN)"},
                                    {"fieldName": "buy_pln", "displayName": "Buy (PLN)"},
                                    {"fieldName": "est_qty_to_buy", "displayName": "~Qty"},
                                    {"fieldName": "latest_price_pln", "displayName": "Price (PLN)"},
                                    {"fieldName": "current_weight_pct", "displayName": "Before %"},
                                    {"fieldName": "new_weight_pct", "displayName": "After %"},
                                    {"fieldName": "target_weight_pct", "displayName": "Target %"},
                                ]},
                                "frame": {"showTitle": True, "title": "Next Deposit Split (buy-only, no selling)"},
                            },
                        },
                        "position": {"x": 0, "y": 18, "width": 6, "height": 5},
                    },
                ],
            }
        ],
    }


def ensure_dashboard(w: WorkspaceClient, ws_dir: str, host: str) -> str:
    whs = list(w.warehouses.list())
    if not whs:
        raise RuntimeError("No SQL Warehouse found in Databricks workspace.")
    wh_id = whs[0].id

    existing = [d for d in w.lakeview.list() if d.display_name == DASHBOARD_NAME]
    if existing:
        dash_id = existing[0].dashboard_id
        cur = w.lakeview.get(dash_id)
        w.lakeview.update(
            dashboard_id=dash_id,
            dashboard=Dashboard(
                display_name=DASHBOARD_NAME,
                serialized_dashboard=json.dumps(build_dashboard_spec()),
                etag=cur.etag,
            ),
        )
        w.lakeview.publish(dashboard_id=dash_id, warehouse_id=wh_id, embed_credentials=True)
        print(f"[UPDATED & PUBLISHED DASHBOARD] {DASHBOARD_NAME} (id={dash_id})")
    else:
        created = w.lakeview.create(
            Dashboard(
                display_name=DASHBOARD_NAME,
                parent_path=ws_dir,
                serialized_dashboard=json.dumps(build_dashboard_spec()),
            )
        )
        dash_id = created.dashboard_id
        w.lakeview.publish(dashboard_id=dash_id, warehouse_id=wh_id, embed_credentials=True)
        print(f"[CREATED & PUBLISHED DASHBOARD] {DASHBOARD_NAME} (id={dash_id})")
    return f"{host}/dashboardsv3/{dash_id}/published"


def format_discord_message(payload: dict, dash_url: str) -> dict:
    s = payload["summary"][0]
    dep = float(payload["deposit_pln"])
    plan = payload["deposit_plan"]

    to_buy = [r for r in plan if float(r["buy_pln"]) > 0]
    name_w = max((len(r["name"]) for r in to_buy), default=12)
    buy_lines = [
        f"{r['name']:<{name_w}}  {r['buy_pln']:>7.2f} PLN  (~{r['est_qty_to_buy']:.4f} szt)  {r['current_weight_pct']:.1f}% -> {r['new_weight_pct']:.1f}%"
        for r in to_buy
    ]
    skipped = [r["name"] for r in plan if float(r["buy_pln"]) <= 0]

    desc = "```\n" + "\n".join(buy_lines) + "\n```"
    if skipped:
        desc += f"\nPominięte (nadważone, 0 PLN): `{', '.join(skipped)}`"
    desc += f"\n\n[Otwórz Dashboard w Databricks]({dash_url})"

    return {
        "embeds": [
            {
                "title": f"IKE: Plan wpłaty ({dep:,.0f} PLN) | {s['as_of_date']}",
                "description": desc,
                "color": 0x1F8B4C,
                "fields": [
                    {"name": "Wartość IKE", "value": f"{s['latest_value_pln']:,.2f} PLN", "inline": True},
                    {"name": "VaR 95% 1D", "value": f"{s['var_95_1d_pln']:,.2f} PLN ({s['var_95_1d_pct']}%)", "inline": True},
                    {"name": "CVaR 95% 1D", "value": f"{s['cvar_95_1d_pln']:,.2f} PLN", "inline": True},
                    {"name": "Max Drawdown", "value": f"{s['max_drawdown_pct']}%", "inline": True},
                    {"name": "Zmienność (1Y)", "value": f"{s['ann_vol_pct']}%", "inline": True},
                    {"name": "Sharpe (rf=0)", "value": f"{s['sharpe_rf0']}", "inline": True},
                ],
                "footer": {"text": f"Obliczone w Databricks | Historia w Delta: {payload['history_rows']} dni"},
            }
        ]
    }


def send_discord_notification(payload: dict, dash_url: str) -> None:
    msg = format_discord_message(payload, dash_url)
    webhook_url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
    if not webhook_url:
        print("\n[DISCORD PREVIEW — brak DISCORD_WEBHOOK_URL w .env]")
        embed = msg["embeds"][0]
        print(embed["title"])
        print(embed["description"])
        return

    resp = requests.post(webhook_url, json=msg, timeout=15)
    resp.raise_for_status()
    print(f"\n[DISCORD SENT] HTTP {resp.status_code}")


def print_table(title: str, rows: list[dict]) -> None:
    print(f"\n=== {title} ===")
    if not rows:
        print("(empty)")
        return
    cols = list(rows[0].keys())
    widths = {c: max(len(c), max(len(str(r.get(c, ""))) for r in rows)) for c in cols}
    print(" | ".join(c.ljust(widths[c]) for c in cols))
    print("-+-".join("-" * widths[c] for c in cols))
    for r in rows:
        print(" | ".join(str(r.get(c, "")).ljust(widths[c]) for c in cols))


def main() -> int:
    load_dotenv(ROOT_DIR / ".env")
    parser = argparse.ArgumentParser(description="Refresh 1Y IKE risk tables, deposit split, dashboard & Discord.")
    parser.add_argument("--dashboard-only", action="store_true", help="Only update and republish the dashboard")
    parser.add_argument("--cloud", action="store_true", help="Download private portfolio.yaml from Databricks Volume")
    parser.add_argument("--deposit", type=float, default=None, help="Override deposit amount in PLN")
    parser.add_argument("--notify", action="store_true", help="Always send deposit split to Discord webhook")
    parser.add_argument("--notify-if-deposit-day", action="store_true", help="Send to Discord on 1st/15th (or Monday catch-up)")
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

    w = WorkspaceClient(host=host, token=token)
    user = w.current_user.me().user_name
    ws_dir = f"/Workspace/Users/{user}/ike_de_lab"

    if args.dashboard_only:
        dash_url = ensure_dashboard(w, ws_dir, host)
        print(f"\nDashboard URL (bookmark this!):\n  {dash_url}")
        return 0

    ensure_volume(w, catalog, schema, volume)
    remote_portfolio = f"/Volumes/{catalog}/{schema}/{volume}/config/portfolio.yaml"

    with tempfile.TemporaryDirectory() as tmp_dir:
        if args.cloud:
            portfolio_path = Path(tmp_dir) / "portfolio.yaml"
            raw_bytes = w.files.download(file_path=remote_portfolio).contents.read()
            portfolio_path.write_bytes(raw_bytes)
            print(f"[CLOUD] Downloaded private config from {remote_portfolio}")
        else:
            portfolio_path = LOCAL_PORTFOLIO
            with portfolio_path.open("rb") as f:
                w.files.upload(file_path=remote_portfolio, contents=f, overwrite=True)
            print(f"[SYNCED] Local portfolio.yaml -> {remote_portfolio}")

        cfg = yaml.safe_load(portfolio_path.read_text(encoding="utf-8"))
        deposit_pln = float(args.deposit) if args.deposit is not None else float(cfg.get("deposit_pln", 500.0))

        print(f"\n[1/4] Fetching fresh 1Y market data (deposit_pln={deposit_pln:.2f})...")
        subprocess.run(
            [sys.executable, str(ROOT_DIR / "04_aws_snowflake" / "prepare_1y_dataset.py"), "--portfolio", str(portfolio_path)],
            check=True,
        )

    print("\n[2/4] Uploading 1Y Parquet files to Databricks Volume...")
    for fname in ("market_prices_1y.parquet", "portfolio_positions.parquet"):
        p = STAGE_DIR / fname
        remote = f"/Volumes/{catalog}/{schema}/{volume}/risk_1y/{fname}"
        with p.open("rb") as f:
            w.files.upload(file_path=remote, contents=f, overwrite=True)
        print(f"[UPLOADED] {remote} ({p.stat().st_size:,} B)")

    nb_remote = f"{ws_dir}/04_ike_1y_risk"
    w.workspace.mkdirs(ws_dir)
    w.workspace.import_(
        path=nb_remote,
        content=base64.b64encode(NOTEBOOK_LOCAL.read_bytes()).decode("utf-8"),
        format=ImportFormat.SOURCE,
        language=Language.PYTHON,
        overwrite=True,
    )

    existing_jobs = list(w.jobs.list(name=JOB_NAME))
    if existing_jobs:
        job_id = existing_jobs[0].job_id
    else:
        job_id = w.jobs.create(
            name=JOB_NAME,
            tasks=[Task(task_key="risk_1y", notebook_task=NotebookTask(notebook_path=nb_remote, source=Source.WORKSPACE))],
        ).job_id

    print(f"\n[3/4] Running Databricks job '{JOB_NAME}' (serverless, deposit_pln={deposit_pln:.2f})...")
    run = w.jobs.run_now(job_id=job_id, notebook_params={"deposit_pln": str(deposit_pln)}).result()
    print(f"[DONE] state={run.state.result_state} | run_id={run.run_id}")

    task_run_id = run.tasks[0].run_id
    out = w.jobs.get_run_output(run_id=task_run_id)
    payload = json.loads(out.notebook_output.result)
    print_table("gold_ike_risk_summary (1Y)", payload["summary"])
    print_table("gold_ike_risk_assets (Rebalancing & Risk)", payload["assets"])
    print_table(f"gold_ike_deposit_plan ({deposit_pln:.2f} PLN)", payload["deposit_plan"])
    print(f"\nDelta history table 'gold_ike_risk_history' row count: {payload['history_rows']}")

    print("\n[4/4] Updating published Databricks AI/BI Dashboard...")
    dash_url = ensure_dashboard(w, ws_dir, host)
    print(f"\nDashboard URL (bookmark this!):\n  {dash_url}")

    should_notify = args.notify or (args.notify_if_deposit_day and is_deposit_day())
    if should_notify:
        send_discord_notification(payload, dash_url)
    elif args.notify_if_deposit_day:
        print("\n[DISCORD SKIPPED] Dzisiaj nie jest 1. ani 15. dzień roboczy miesiąca.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
