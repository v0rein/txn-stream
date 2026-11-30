"""Synthetic bank transactions -> Kafka topic `txn`. ~5% injected anomalies."""
import json, random, time, uuid, sys
from datetime import datetime, timezone
from confluent_kafka import Producer

ACCTS = [f"ACC{n:04d}" for n in range(200)]


def make_event(rng, now=None):
    """Pure: all randomness from `rng`, clock from `now` -> same seed, same event."""
    amt = round(rng.lognormvariate(11, 1), 2)  # IDR
    if rng.random() < 0.05:
        amt *= rng.randint(20, 100)  # anomaly: huge amount
    return {"txn_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
            "account": rng.choice(ACCTS), "amount": amt,
            "type": rng.choice(["DEBIT", "CREDIT", "TRANSFER"]),
            "channel": rng.choice(["ATM", "MOBILE", "POS", "WEB"]),
            "ts": (now or datetime.now(timezone.utc)).isoformat()}


def main():
    p = Producer({"bootstrap.servers": "localhost:19092"})
    rate = float(sys.argv[1]) if len(sys.argv) > 1 else 5  # events/sec
    rng = random.Random()
    try:
        while True:
            e = make_event(rng)
            p.produce("txn", key=e["account"], value=json.dumps(e))
            p.poll(0)
            time.sleep(1 / rate)
    except KeyboardInterrupt:
        pass
    finally:
        left = p.flush(10)  # Ctrl+C would otherwise drop buffered events
        if left:
            print(f"{left} events not delivered", file=sys.stderr)


if __name__ == "__main__":
    main()
