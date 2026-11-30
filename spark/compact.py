# One-shot Iceberg maintenance for lake.bronze.txn. Run with the stream STOPPED:
# remove_orphan_files can delete a file the live writer has written but not yet committed.
from datetime import datetime, timedelta
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("txn-compact")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "hadoop")
    .config("spark.sql.catalog.lake.warehouse", "/warehouse").getOrCreate())
T = "lake.bronze.txn"

def stats(label):
    rows = spark.table(T).count()
    files = spark.sql(f"SELECT count(*) FROM {T}.files").first()[0]
    snaps = spark.sql(f"SELECT count(*) FROM {T}.snapshots").first()[0]
    mans = spark.sql(f"SELECT count(*) FROM {T}.manifests").first()[0]
    print(f"[{label}] rows={rows} data_files={files} manifests={mans} snapshots={snaps}", flush=True)
    return rows

def call(proc, args):
    print(f"{proc}: {spark.sql(f'CALL lake.system.{proc}({args})').collect()}", flush=True)

before = stats("before")
call("rewrite_data_files",
     f"table => 'bronze.txn', options => map('target-file-size-bytes','134217728','min-input-files','2')")
call("rewrite_manifests", "table => 'bronze.txn'")
now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
call("expire_snapshots", f"table => 'bronze.txn', older_than => TIMESTAMP '{now}', retain_last => 1")
# 3 days: anything younger may belong to an in-flight write.
old = (datetime.now() - timedelta(days=3)).strftime("%Y-%m-%d %H:%M:%S")
call("remove_orphan_files", f"table => 'bronze.txn', older_than => TIMESTAMP '{old}'")
after = stats("after")
assert before == after, f"ROW COUNT CHANGED {before} -> {after}"
