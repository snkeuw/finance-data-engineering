import argparse
import json
import sys
import time
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from common.market_data import fetch_intraday_bars, fetch_latest_snapshot, load_portfolio


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay real IKE intraday bars into Kafka.")
    parser.add_argument("--topic", default="ike_ticks")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--limit", type=int, default=30, help="Number of latest bars to send (0 = all)")
    parser.add_argument("--delay", type=float, default=0.1, help="Delay between messages in seconds")
    args = parser.parse_args()

    portfolio = load_portfolio()
    _, fx_rates = fetch_latest_snapshot(portfolio)
    bars = fetch_intraday_bars(portfolio, period="1d", interval="5m")
    if args.limit > 0:
        bars = bars.tail(args.limit)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    sent = 0
    try:
        for _, row in bars.iterrows():
            ticker = str(row["ticker"])
            curr = str(row["currency"])
            close = float(row["close"])
            fx = float(fx_rates[curr])
            event = {
                "timestamp": row["timestamp"].isoformat(),
                "ticker": ticker,
                "currency": curr,
                "close": round(close, 4),
                "volume": int(row["volume"]) if pd.notna(row["volume"]) else 0,
                "fx_to_pln": round(fx, 4),
                "price_pln": round(close * fx, 4),
            }
            meta = producer.send(args.topic, key=ticker, value=event).get(timeout=10)
            sent += 1
            print(
                f"[SENT] p={meta.partition} offset={meta.offset:<4} key={ticker:<12} "
                f"close={event['close']:>8.2f} {curr} -> {event['price_pln']:>8.2f} PLN | {event['timestamp']}"
            )
            if args.delay > 0:
                time.sleep(args.delay)
    finally:
        producer.flush()
        producer.close()

    print(f"\nDone. Sent {sent} messages to topic '{args.topic}'.")


if __name__ == "__main__":
    main()
