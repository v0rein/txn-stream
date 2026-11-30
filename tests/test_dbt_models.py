"""Run dbt against a generated fixture and assert on the marts. Usage: python tests/test_dbt_models.py"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
# conda on Windows puts dbt in Scripts/, a POSIX venv or CI runner next to python or on PATH
DBT = shutil.which("dbt", path=f"{Path(sys.executable).parent / 'Scripts'}{os.pathsep}{Path(sys.executable).parent}") or shutil.which("dbt")
assert DBT, "dbt executable not found"


def run(args, **kw):
    return subprocess.run(args, capture_output=True, text=True, encoding="utf-8", **kw)


def main():
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        pq = tmp / "bronze.parquet"
        db = tmp / "test.duckdb"
        r = run([sys.executable, "-I", str(ROOT / "scripts" / "make_fixture.py"), str(pq)])
        assert r.returncode == 0, r.stderr

        # throwaway profile: keeps warehouse/analytics.duckdb untouched
        (tmp / "profiles.yml").write_text(
            f"txn_stream:\n  target: test\n  outputs:\n    test:\n      type: duckdb\n      path: '{db.as_posix()}'\n"
        )
        loc = f"read_parquet('{pq.as_posix()}')"
        r = run(
            [str(DBT), "build", "--profiles-dir", str(tmp), "--project-dir", str(ROOT / "dbt"),
             "--target-path", str(tmp / "target"), "--log-path", str(tmp / "logs"),
             "--vars", json.dumps({"bronze_location": loc})],
            env={**os.environ, "PYTHONIOENCODING": "utf-8", "DBT_PROFILES_DIR": str(tmp)},
        )
        print(r.stdout[-1500:])
        assert r.returncode == 0, f"dbt build failed:\n{r.stdout}\n{r.stderr}"
        m = re.search(r"PASS=(\d+) WARN=(\d+) ERROR=(\d+)", r.stdout)
        assert m and m[1] != "0" and m[2] == m[3] == "0", f"dbt tests not all green: {m and m[0]}"

        con = duckdb.connect(str(db), read_only=True)
        q = lambda s: con.execute(s).fetchall()

        # dedup keeps the latest ingested_at
        assert q("select amount from stg_txn where txn_id='dup-1'") == [(11.0,)], "dedup kept wrong row"

        # quarantine: rejected row present with reason, absent from stg_txn
        assert q("select reason from quarantine_txn where txn_id='bad-0'") == [("non_positive_amount",)]
        assert q("select count(*) from stg_txn where txn_id='bad-0'") == [(0,)]
        assert q("select amount, reason from quarantine_txn where txn_id='dup-1'") == [(10.0, "superseded_duplicate")]

        # partition: no loss, no overlap
        src = q(f"select count(*) from {loc}")[0][0]
        stg, quar = q("select (select count(*) from stg_txn), (select count(*) from quarantine_txn)")[0]
        assert stg + quar == src, f"{stg}+{quar} != {src}"
        # overlap check at row level: a txn_id/ingested_at pair must be in exactly one side
        assert q("select count(*) from stg_txn s join quarantine_txn x using (txn_id, ingested_at)") == [(0,)]

        # anomaly detection: well-sampled outlier flagged, small-sample not
        flagged = {r[0] for r in q("select txn_id from fct_anomalies")}
        assert "big-outlier" in flagged, flagged
        assert "small-1" not in flagged, flagged
        assert "mid-outlier" not in flagged, "n=15 account flagged: min-sample guard missing"
        assert flagged == {"big-outlier"}, flagged

    print("ok")


if __name__ == "__main__":
    main()
