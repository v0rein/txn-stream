"""Synthetic bank transactions -> Kafka topic `txn`. ~5% injected anomalies."""
import json, random, time, uuid, sys
from datetime import datetime, timezone
from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "localhost:19092"})
rate = float(sys.argv[1]) if len(sys.argv) > 1 else 5  # events/sec
accts = [f"ACC{n:04d}" for n in range(200)]
try:
    while True:
        amt = round(random.lognormvariate(11, 1), 2)  # IDR
        if random.random() < 0.05:
            amt *= random.randint(20, 100)  # anomaly: huge amount
        e = {"txn_id": str(uuid.uuid4()), "account": random.choice(accts),
             "amount": amt, "type": random.choice(["DEBIT", "CREDIT", "TRANSFER"]),
             "channel": random.choice(["ATM", "MOBILE", "POS", "WEB"]),
             "ts": datetime.now(timezone.utc).isoformat()}
        p.produce("txn", key=e["account"], value=json.dumps(e))
        p.poll(0)
        time.sleep(1 / rate)
except KeyboardInterrupt:
    pass
finally:
    left = p.flush(10)  # Ctrl+C would otherwise drop buffered events
    if left:
        print(f"{left} events not delivered", file=sys.stderr)
