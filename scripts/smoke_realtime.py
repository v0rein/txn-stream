"""End-to-end check of the realtime lane: Redpanda -> ClickHouse. Needs `--profile realtime` up.
python scripts/smoke_realtime.py [N]  -> exit 0 and prints latency, or exit 1."""
import json, random, sys, time, urllib.request
from datetime import datetime, timezone
from pathlib import Path
from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "producer"))
import producer

N = int(sys.argv[1]) if len(sys.argv) > 1 else 200
TIMEOUT = 60
CH = "http://localhost:8123/"

def ch(sql):
    with urllib.request.urlopen(urllib.request.Request(CH, sql.encode()), timeout=10) as r:  # POST: big IN lists overflow a GET URL
        return r.read().decode().strip()

# Fixed seed -> same txn_ids every run; only `ts` (clock) differs. FINAL keeps the last-inserted row per txn_id,
# so counting rows with ts >= start proves *this* run's events landed, with no cleanup of old rows.
start = datetime.now(timezone.utc).replace(microsecond=0)  # raw.ts is ms-truncated: a us-exact start would exclude the first events
rng = random.Random(1234)
evs = [producer.make_event(rng) for _ in range(N)]
ids = ",".join(f"'{e['txn_id']}'" for e in evs)
q = f"SELECT count() FROM txn.raw FINAL WHERE txn_id IN ({ids}) AND ts >= toDateTime64('{start:%Y-%m-%d %H:%M:%S}', 0, 'UTC')"

p = Producer({"bootstrap.servers": "localhost:19092"})
t0 = time.monotonic()
for e in evs:
    p.produce("txn", key=e["account"], value=json.dumps(e))
assert p.flush(30) == 0, "events not delivered to Redpanda"
t_flushed = time.monotonic()

seen = 0
while time.monotonic() - t0 < TIMEOUT:
    seen = int(ch(q))
    if seen == N:
        break
    time.sleep(0.2)
t1 = time.monotonic()
print(f"produced {N}, found {seen}; produce+flush {t_flushed - t0:.2f}s, first produce -> all queryable {t1 - t0:.2f}s")
assert seen == N, f"FAIL: {seen}/{N} events in ClickHouse after {TIMEOUT}s"
print("PASS")
