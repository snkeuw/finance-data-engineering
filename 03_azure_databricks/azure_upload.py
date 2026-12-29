import argparse
import os
import sys
from pathlib import Path

from azure.storage.filedatalake import DataLakeServiceClient
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent


def main() -> int:
    load_dotenv(ROOT_DIR / ".env")

    parser = argparse.ArgumentParser(description="Upload partitioned IKE Parquet files to Azure ADLS Gen2.")
    parser.add_argument("--local-dir", default=str(ROOT_DIR / "data" / "eod"))
    parser.add_argument("--remote-prefix", default="eod")
    parser.add_argument("--dry-run", action="store_true", help="List files and target paths without uploading")
    args = parser.parse_args()

    local_dir = Path(args.local_dir)
    files = sorted(local_dir.rglob("*.parquet"))
    if not files:
        print(f"No .parquet files found in {local_dir}")
        return 1

    container = os.getenv("AZURE_CONTAINER_NAME", "raw-ike").strip() or "raw-ike"

    if args.dry_run:
        for p in files:
            rel = p.relative_to(local_dir).as_posix()
            remote_path = f"{args.remote_prefix}/{rel}"
            print(f"[DRY-RUN] {rel} -> {container}/{remote_path} ({p.stat().st_size} B)")
        print(f"\nFound {len(files)} Parquet files ready for upload to ADLS Gen2 container '{container}'.")
        return 0

    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "").strip()
    if not conn_str:
        print("ERROR: AZURE_STORAGE_CONNECTION_STRING is empty. Fill it in .env and re-run.")
        return 1

    service = DataLakeServiceClient.from_connection_string(conn_str)
    fs_client = service.get_file_system_client(container)

    for p in files:
        rel = p.relative_to(local_dir).as_posix()
        remote_path = f"{args.remote_prefix}/{rel}"
        file_client = fs_client.get_file_client(remote_path)
        with p.open("rb") as f:
            file_client.upload_data(f, overwrite=True)
        print(f"[UPLOADED] {remote_path} ({p.stat().st_size} B)")

    remote_files = [
        item for item in fs_client.get_paths(path=args.remote_prefix)
        if not item.is_directory
    ]
    total_bytes = sum(item.content_length or 0 for item in remote_files)
    print(f"\nVerified in ADLS Gen2 '{container}/{args.remote_prefix}': {len(remote_files)} files, {total_bytes:,} B total.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
