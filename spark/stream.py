from pyspark.sql import SparkSession, functions as F, types as T

spark = (SparkSession.builder.appName("txn-stream")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "hadoop")
    .config("spark.sql.catalog.lake.warehouse", "/warehouse").getOrCreate())
spark.sql("CREATE TABLE IF NOT EXISTS lake.bronze.txn (txn_id string, account string, amount double, type string, channel string, ts timestamp, ingested_at timestamp) USING iceberg")

schema = T.StructType([T.StructField(n, T.StringType()) for n in ("txn_id", "account", "type", "channel", "ts")]
                      + [T.StructField("amount", T.DoubleType())])
df = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "redpanda:9092")
      .option("subscribe", "txn").option("startingOffsets", "earliest").load()
      .select(F.from_json(F.col("value").cast("string"), schema).alias("e")).select("e.*")
      .withColumn("ts", F.to_timestamp("ts")).withColumn("ingested_at", F.current_timestamp())
      .select("txn_id", "account", "amount", "type", "channel", "ts", "ingested_at")
      .filter("txn_id is not null and amount is not null")   # ponytail: bad rows dropped, add DLQ topic later
      .withWatermark("ts", "10 minutes").dropDuplicates(["txn_id"]))  # idempotent on replay
(df.writeStream.format("iceberg").outputMode("append").trigger(processingTime="10 seconds")
   .option("checkpointLocation", "/warehouse/_chk/bronze_txn").toTable("lake.bronze.txn").awaitTermination())
