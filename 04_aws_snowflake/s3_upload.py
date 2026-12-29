import argparse
import os
import sys
from pathlib import Path

import boto3
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent


def main() -> int:
    load_dotenv(ROOT_DIR / ".env")

    parser = argparse.ArgumentParser(description="Upload IKE 1y Parquet files to AWS S3.")
    parser.add_argument("--local-dir", default=str(ROOT_DIR / "data" / "snowflake_stage"))
    parser.add_argument("--prefix", default="ike")
    parser.add_argument("--dry-run", action="store_true", help="List files and target S3 URIs without uploading")
    args = parser.parse_args()

    local_dir = Path(args.local_dir)
    files = sorted(local_dir.glob("*.parquet"))
    if not files:
        print(f"No .parquet files found in {local_dir}. Run prepare_1y_dataset.py first.")
        return 1

    bucket = os.getenv("AWS_S3_BUCKET", "").strip()
    region = os.getenv("AWS_REGION", "eu-central-1").strip() or "eu-central-1"

    if args.dry_run:
        target_bucket = bucket or "<your-s3-bucket>"
        for p in files:
            print(f"[DRY-RUN] {p.name} -> s3://{target_bucket}/{args.prefix}/{p.name} ({p.stat().st_size:,} B)")
        print(f"\nFound {len(files)} Parquet files ready for upload to AWS S3 (region={region}).")
        return 0

    access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    if not bucket or not access_key or not secret_key:
        print("ERROR: AWS_S3_BUCKET, AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY missing in .env")
        return 1

    s3 = boto3.client(
        "s3",
        region_name=region,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )

    for p in files:
        key = f"{args.prefix}/{p.name}"
        s3.upload_file(str(p), bucket, key)
        print(f"[UPLOADED] s3://{bucket}/{key} ({p.stat().st_size:,} B)")

    resp = s3.list_objects_v2(Bucket=bucket, Prefix=f"{args.prefix}/")
    objs = resp.get("Contents", [])
    total_bytes = sum(o["Size"] for o in objs)
    print(f"\nVerified in S3 's3://{bucket}/{args.prefix}/': {len(objs)} files, {total_bytes:,} B total.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
