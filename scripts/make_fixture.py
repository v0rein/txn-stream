"""Write a deterministic bronze-shaped Parquet fixture: python -I scripts/make_fixture.py OUT.parquet"""
import random
import sys
from datetime import datetime, timedelta

import duckdb

T0 = datetime(2026, 1, 1, 12, 0, 0)


def rows():
    rnd = random.Random(42)
    out = []
    # ACC_BIG: 40 normal rows (~100) + one extreme outlier -> must be flagged
    for i in range(40):
        t = T0 + timedelta(seconds=i * 7)
        out.append((f"big-{i}", "ACC_BIG", round(rnd.uniform(80, 120), 2), "DEBIT", "WEB", t, t))
    t = T0 + timedelta(minutes=10)
    out.append(("big-outlier", "ACC_BIG", 100000.0, "TRANSFER", "ATM", t, t))
    # ACC_SMALL: 2 rows incl. extreme value -> must NOT be flagged (n < 30)
    out.append(("small-0", "ACC_SMALL", 50.0, "CREDIT", "POS", T0, T0))
    out.append(("small-1", "ACC_SMALL", 1000000.0, "CREDIT", "MOBILE", T0, T0))
    # ACC_MID: 14 normal + 1 outlier -> z ~3.7 (reachable, >3) but n=15 < 30: only the guard excludes it
    for i in range(14):
        t = T0 + timedelta(seconds=i * 5)
        out.append((f"mid-{i}", "ACC_MID", round(rnd.uniform(80, 120), 2), "DEBIT", "POS", t, t))
    out.append(("mid-outlier", "ACC_MID", 100000.0, "DEBIT", "POS", T0, T0))
    # duplicate txn_id, two deliveries: stg_txn keeps the later ingested_at
    out.append(("dup-1", "ACC_DUP", 10.0, "DEBIT", "WEB", T0, T0 + timedelta(seconds=1)))
    out.append(("dup-1", "ACC_DUP", 11.0, "DEBIT", "WEB", T0, T0 + timedelta(seconds=9)))
    # rejected by stg_txn
    out.append(("bad-0", "ACC_DUP", -5.0, "DEBIT", "WEB", T0, T0))
    return out


def main(path):
    con = duckdb.connect()
    con.execute(
        "create table t (txn_id varchar, account varchar, amount double, type varchar,"
        " channel varchar, ts timestamp, ingested_at timestamp)"
    )
    con.executemany("insert into t values (?,?,?,?,?,?,?)", rows())
    con.execute("copy t to '" + path.replace("'", "''") + "' (format parquet)")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: make_fixture.py OUT.parquet")
    main(sys.argv[1])
