import argparse
import json
import sys
from pathlib import Path

from kafka import KafkaConsumer

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from common.market_data import load_portfolio


def main() -> None:
    parser = argparse.ArgumentParser(description="Watch IKE ticks in Kafka and print price alerts.")
    parser.add_argument("--topic", default="ike_ticks")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--group", default="ike-alerts-group")
    parser.add_argument("--threshold", type=float, default=0.15, help="Alert threshold in %%")
    parser.add_argument("--idle-timeout", type=int, default=0, help="Exit after N idle seconds (0 = forever)")
    args = parser.parse_args()

    portfolio = load_portfolio()
    qty_map = {p["ticker"]: float(p["qty"]) for p in portfolio["positions"]}

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        group_id=args.group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=args.idle_timeout * 1000 if args.idle_timeout > 0 else float("inf"),
    )

    last_price: dict[str, float] = {}
    processed = 0
    alerts = 0

    try:
        for msg in consumer:
            ev = msg.value
            ticker = ev["ticker"]
            price_pln = float(ev["price_pln"])
            prev = last_price.get(ticker)
            if prev is not None and prev > 0:
                pct = (price_pln - prev) / prev * 100.0
                if abs(pct) >= args.threshold:
                    alerts += 1
                    print(
                        f"[ALERT] p={msg.partition} off={msg.offset:<4} {ticker:<12} "
                        f"{prev:>7.2f} -> {price_pln:>7.2f} PLN ({pct:+.2f}%) | {ev['timestamp']}"
                    )
            last_price[ticker] = price_pln
            processed += 1
    except KeyboardInterrupt:
        pass
    finally:
        if processed > 0:
            consumer.commit()
        consumer.close()

    valued = sum(last_price[t] * qty_map.get(t, 0.0) for t in last_price)
    print(f"\n[ike-alerts-group] Processed={processed} | Alerts={alerts} | Seen positions value={valued:,.2f} PLN")


if __name__ == "__main__":
    main()
