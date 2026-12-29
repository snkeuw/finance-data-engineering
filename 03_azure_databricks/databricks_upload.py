import argparse
import os
import sys
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import VolumeType
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent


def ensure_volume(w: WorkspaceClient, catalog: str, schema: str, volume: str) -> None:
    existing = {v.name for v in w.volumes.list(catalog_name=catalog, schema_name=schema)}
    if volume not in existing:
        w.volumes.create(
            catalog_name=catalog,
            schema_name=schema,
            name=volume,
            volume_type=VolumeType.MANAGED,
            comment="Raw Parquet files for IKE DE lab",
        )
        print(f"[CREATED VOLUME] {catalog}.{schema}.{volume}")


def main() -> int:
    load_dotenv(ROOT_DIR / ".env")

    parser = argparse.ArgumentParser(description="Upload IKE Parquet files to a Databricks Unity Catalog Volume.")
    parser.add_argument("--local-dir", default=str(ROOT_DIR / "data" / "eod"))
    parser.add_argument("--remote-prefix", default="eod")
    parser.add_argument("--dry-run", action="store_true", help="List target volume paths without uploading")
    args = parser.parse_args()

    local_dir = Path(args.local_dir)
    files = sorted(local_dir.rglob("*.parquet"))
    if not files:
        print(f"No .parquet files found in {local_dir}")
        return 1

    catalog = os.getenv("DATABRICKS_CATALOG", "workspace").strip() or "workspace"
    schema = os.getenv("DATABRICKS_SCHEMA", "default").strip() or "default"
    volume = os.getenv("DATABRICKS_VOLUME", "raw_ike").strip() or "raw_ike"
    volume_root = f"/Volumes/{catalog}/{schema}/{volume}/{args.remote_prefix}"

    if args.dry_run:
        for p in files:
            rel = p.relative_to(local_dir).as_posix()
            print(f"[DRY-RUN] {rel} -> {volume_root}/{rel} ({p.stat().st_size} B)")
        print(f"\nFound {len(files)} Parquet files ready for upload to '{volume_root}'.")
        return 0

    host = os.getenv("DATABRICKS_HOST", "").strip().rstrip("/")
    token = os.getenv("DATABRICKS_TOKEN", "").strip()
    if not host or not token:
        print("ERROR: DATABRICKS_HOST or DATABRICKS_TOKEN is empty. Fill both in .env and re-run.")
        return 1

    w = WorkspaceClient(host=host, token=token)
    ensure_volume(w, catalog, schema, volume)

    for p in files:
        rel = p.relative_to(local_dir).as_posix()
        remote_path = f"{volume_root}/{rel}"
        with p.open("rb") as f:
            w.files.upload(file_path=remote_path, contents=f, overwrite=True)
        print(f"[UPLOADED] {remote_path} ({p.stat().st_size} B)")

    entries = sorted(e.name for e in w.files.list_directory_contents(volume_root) if e.name)
    print(f"\nVerified in Databricks Volume '{volume_root}': {len(entries)} entries -> {entries}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
