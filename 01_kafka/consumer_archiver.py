import argparse
import json
import time
from pathlib import Path

import pandas as pd
from kafka import KafkaConsumer

ROOT_DIR = Path(__file__).resolve().parent.parent


def flush_batch(rows: list[dict], out_dir: Path, batch_idx: int) -> None:
    df = pd.DataFrame(rows)
    df["date"] = df["timestamp"].str.slice(0, 10)
    for d, part_df in df.groupby("date"):
        day_dir = out_dir / f"date={d}"
        day_dir.mkdir(parents=True, exist_ok=True)
        min_off = int(part_df["kafka_offset"].min())
        max_off = int(part_df["kafka_offset"].max())
        out_path = day_dir / f"batch_{int(time.time() * 1000)}_{batch_idx}_{min_off}_{max_off}.parquet"
        part_df.drop(columns=["date"]).to_parquet(out_path, index=False)
        rel = out_path.relative_to(ROOT_DIR)
        print(f"[SAVED] {len(part_df)} rows -> {rel}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Archive IKE ticks from Kafka into partitioned Parquet files.")
    parser.add_argument("--topic", default="ike_ticks")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--group", default="ike-archiver-group")
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--out-dir", default=str(ROOT_DIR / "data" / "stream"))
    parser.add_argument("--idle-timeout", type=int, default=0, help="Exit after N idle seconds (0 = forever)")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        group_id=args.group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=args.idle_timeout * 1000 if args.idle_timeout > 0 else float("inf"),
    )

    buffer: list[dict] = []
    total = 0
    batch_idx = 0

    try:
        for msg in consumer:
            row = dict(msg.value)
            row["kafka_partition"] = msg.partition
            row["kafka_offset"] = msg.offset
            buffer.append(row)
            total += 1

            if len(buffer) >= args.batch_size:
                batch_idx += 1
                flush_batch(buffer, out_dir, batch_idx)
                consumer.commit()
                buffer.clear()
    except KeyboardInterrupt:
        pass
    finally:
        if buffer:
            batch_idx += 1
            flush_batch(buffer, out_dir, batch_idx)
            consumer.commit()
        consumer.close()

    print(f"\nArchived {total} messages to {out_dir}.")


if __name__ == "__main__":
    main()
