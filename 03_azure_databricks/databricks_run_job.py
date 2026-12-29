import base64
import json
import os
import sys
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import NotebookTask, Source, Task, TaskDependency
from databricks.sdk.service.workspace import ImportFormat, Language
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
NOTEBOOKS_DIR = Path(__file__).resolve().parent / "notebooks"
JOB_NAME = "ike-medallion-pipeline"

NOTEBOOK_FILES = [
    ("bronze", "01_bronze_ingest.py", []),
    ("silver", "02_silver_clean.py", ["bronze"]),
    ("gold", "03_gold_metrics.py", ["silver"]),
]


def upload_notebooks(w: WorkspaceClient, ws_dir: str) -> dict[str, str]:
    w.workspace.mkdirs(ws_dir)
    paths: dict[str, str] = {}
    for task_key, filename, _ in NOTEBOOK_FILES:
        local_path = NOTEBOOKS_DIR / filename
        remote_path = f"{ws_dir}/{local_path.stem}"
        content_b64 = base64.b64encode(local_path.read_bytes()).decode("utf-8")
        w.workspace.import_(
            path=remote_path,
            content=content_b64,
            format=ImportFormat.SOURCE,
            language=Language.PYTHON,
            overwrite=True,
        )
        paths[task_key] = remote_path
        print(f"[IMPORTED] {filename} -> {remote_path}")
    return paths


def ensure_job(w: WorkspaceClient, nb_paths: dict[str, str]) -> int:
    tasks = [
        Task(
            task_key=task_key,
            notebook_task=NotebookTask(notebook_path=nb_paths[task_key], source=Source.WORKSPACE),
            depends_on=[TaskDependency(task_key=dep) for dep in deps] or None,
        )
        for task_key, _, deps in NOTEBOOK_FILES
    ]
    existing = list(w.jobs.list(name=JOB_NAME))
    if existing:
        job_id = existing[0].job_id
        print(f"[FOUND JOB] {JOB_NAME} (job_id={job_id})")
        return job_id

    created = w.jobs.create(name=JOB_NAME, tasks=tasks)
    print(f"[CREATED JOB] {JOB_NAME} (job_id={created.job_id})")
    return created.job_id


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
    host = os.getenv("DATABRICKS_HOST", "").strip().rstrip("/")
    token = os.getenv("DATABRICKS_TOKEN", "").strip()
    if not host or not token:
        print("ERROR: DATABRICKS_HOST or DATABRICKS_TOKEN missing in .env")
        return 1

    w = WorkspaceClient(host=host, token=token)
    user = w.current_user.me().user_name
    ws_dir = f"/Workspace/Users/{user}/ike_de_lab"

    nb_paths = upload_notebooks(w, ws_dir)
    job_id = ensure_job(w, nb_paths)

    print(f"\n[RUNNING JOB] {JOB_NAME} (serverless)...")
    run = w.jobs.run_now(job_id=job_id).result()
    print(f"[DONE] state={run.state.result_state} | run_id={run.run_id} | url={run.run_page_url}")

    for t in run.tasks or []:
        if t.task_key == "gold":
            out = w.jobs.get_run_output(run_id=t.run_id)
            payload = json.loads(out.notebook_output.result)
            print_table("gold_ike_daily", payload["gold_ike_daily"])
            print_table("gold_ike_assets", payload["gold_ike_assets"])
            print_table("DESCRIBE HISTORY workspace.default.silver_ike", payload["silver_history"])
            print(f"\nTime Travel check -> VERSION AS OF 0 row count: {payload['time_travel_v0_count']}")
        elif t.task_key in ("bronze", "silver"):
            out = w.jobs.get_run_output(run_id=t.run_id)
            print(f"[{t.task_key}] output={out.notebook_output.result}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
