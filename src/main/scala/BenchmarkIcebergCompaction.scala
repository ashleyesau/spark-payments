

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object BenchmarkIcebergCompaction {
  def main(args: Array[String]): Unit = {
    require(args.length == 2)

    val snapshotId = args(0).toLong
    val outputPath = args(1)

    val spark = SparkSession.builder()
      .appName(s"EXP-016 Read Snapshot $snapshotId")
      .config("spark.sql.adaptive.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val start = System.nanoTime()

      val payments = spark.read
        .option("snapshot-id", snapshotId.toString)
        .table("lab.compaction.payments")

      val completed = col("is_gpv")
      val refund = col("event_type") === "refund"
      val chargeback = col("event_type") === "chargeback"

      val daily = payments
        .groupBy("merchant_id", "event_date")
        .agg(
          count("*").as("txn_count"),
          count(when(completed, 1))
            .as("completed_payment_count"),
          sum(when(completed, col("amount_minor")).otherwise(0L))
            .as("gross_gpv_minor"),
          sum(when(refund, col("amount_minor")).otherwise(0L))
            .as("refund_volume_minor"),
          sum(when(chargeback, col("amount_minor")).otherwise(0L))
            .as("chargeback_volume_minor")
        )
        .withColumn("net_gpv_minor",
          col("gross_gpv_minor") -
          col("refund_volume_minor") -
          col("chargeback_volume_minor")
        )

      daily.write
        .option("compression", "snappy")
        .parquet(outputPath)

      val elapsed = (System.nanoTime() - start) / 1e9

      println(s"Snapshot: $snapshotId")
      println(s"Application: ${spark.sparkContext.applicationId}")
      println(f"Execution time: $elapsed%.3f seconds")

      val reference = spark.read
        .schema("""
          merchant_id STRING,
          event_date DATE,
          txn_count BIGINT,
          completed_payment_count BIGINT,
          gross_gpv_minor BIGINT,
          refund_volume_minor BIGINT,
          chargeback_volume_minor BIGINT
        """)
        .option("header", "true")
        .option("mode", "FAILFAST")
        .csv("data/scale/1m/daily_gpv_reference.csv")
        .withColumn("net_gpv_minor",
          col("gross_gpv_minor") -
          col("refund_volume_minor") -
          col("chargeback_volume_minor")
        )

      val actual = spark.read.parquet(outputPath)

      val mismatches = actual.exceptAll(reference)
        .union(reference.exceptAll(actual))
        .count()

      val transactions = actual
        .agg(sum("txn_count"))
        .first()
        .getLong(0)

      val groups = actual.count()

      println(s"Transactions: $transactions")
      println(s"Daily merchant groups: $groups")
      println(s"Mismatched rows: $mismatches")

      require(transactions == 1000000L)
      require(groups == 20763L)
      require(mismatches == 0L)

    } finally {
      spark.stop()
    }
  }
}
