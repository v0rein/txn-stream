"""Plain-script checks for producer.make_event. No broker, no pytest: python tests/test_producer.py"""
import random, sys, uuid
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "producer"))
import producer  # must not connect to Kafka on import

N = 2000
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
rng = random.Random(42)
evs = [producer.make_event(rng) for _ in range(N)]


def check(name, ok):
    print(("PASS " if ok else "FAIL ") + name)
    if not ok:
        check.failed = True
check.failed = False

# producer emits 6 keys; ingested_at is added by Spark, not here
check("exact key set", all(set(e) == {"txn_id", "account", "amount", "type", "channel", "ts"} for e in evs))
check("amount positive float", all(isinstance(e["amount"], float) and e["amount"] > 0 for e in evs))


def ts_ok(s):
    d = datetime.fromisoformat(s)
    return d.tzinfo is not None and d.utcoffset().total_seconds() == 0
check("ts tz-aware UTC", all(ts_ok(e["ts"]) for e in evs))
check("type allowed", {e["type"] for e in evs} <= {"DEBIT", "CREDIT", "TRANSFER"})
check("channel allowed", {e["channel"] for e in evs} <= {"ATM", "MOBILE", "POS", "WEB"})
check("account allowed", all(e["account"] in producer.ACCTS for e in evs))
check("txn_id valid uuid4", all(str(uuid.UUID(e["txn_id"])) == e["txn_id"] and uuid.UUID(e["txn_id"]).version == 4 for e in evs))
check("txn_id unique", len({e["txn_id"] for e in evs}) == N)
a = [producer.make_event(random.Random(7), NOW) for _ in range(3)]
b = [producer.make_event(random.Random(7), NOW) for _ in range(3)]
check("same seed -> identical events", a == b)

# Anomalies are not flagged in the event, so count amounts > e^14 (~1.2M IDR): a normal
# lognormal(11,1) exceeds it ~0.13% of the time, an anomaly ~85% -> expected ~4.4%.
# Seeds are fixed so this is deterministic; band 2%-8% is ~5 sigma at N=2000 anyway.
for seed in (1, 2, 3):
    r = random.Random(seed)
    big = sum(producer.make_event(r)["amount"] > 2.718281828 ** 14 for _ in range(N))
    check(f"anomaly rate seed={seed} ({big / N:.2%}) in [2%,8%]", 0.02 <= big / N <= 0.08)

sys.exit(1 if check.failed else 0)
