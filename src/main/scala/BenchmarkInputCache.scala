import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object BenchmarkInputCache {

  def main(args: Array[String]): Unit = {

    require(args.length == 4)

    val mode = args(0)
    val output = args(1)
    val root = args(2)
    val expectedRows = args(3).toLong

    require(mode == "wide" || mode == "narrow")

    val spark = SparkSession.builder()
      .appName(s"Input Cache Benchmark - $mode")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val payments = spark.read
        .parquet(s"$root/silver/enriched_payments")

      val input = if (mode == "narrow") {
        payments.select(
          "merchant_id",
          "event_date",
          "amount_minor",
          "event_type",
          "is_gpv"
        )
      } else {
        payments
      }

      val cacheStart = System.nanoTime()

      input.persist(StorageLevel.MEMORY_AND_DISK)

      val rows = input.count()

      val cacheTime = (System.nanoTime() - cacheStart) / 1e9

      require(rows == expectedRows)

      println(s"Cached columns: ${input.columns.length}")
      println(s"Input rows: $rows")
      println(f"Cache build time: $cacheTime%.3f seconds")

      spark.sparkContext.getRDDStorageInfo.foreach { info =>
        println(s"Cached partitions: ${info.numCachedPartitions}")
        println(s"Cached memory bytes: ${info.memSize}")
        println(s"Cached disk bytes: ${info.diskSize}")
      }

      val start = System.nanoTime()

      val daily = input
        .groupBy("merchant_id", "event_date")
        .agg(
          count("*").as("txn_count"),
          count(when(col("is_gpv"), 1))
            .as("completed_payment_count"),
          sum(when(col("is_gpv"), col("amount_minor")).otherwise(0L))
            .as("gross_gpv_minor"),
          sum(when(col("event_type") === "refund", col("amount_minor")).otherwise(0L))
            .as("refund_volume_minor"),
          sum(when(col("event_type") === "chargeback", col("amount_minor")).otherwise(0L))
            .as("chargeback_volume_minor")
        )
        .withColumn("net_gpv_minor",
          col("gross_gpv_minor") -
          col("refund_volume_minor") -
          col("chargeback_volume_minor")
        )

      daily.write.parquet(output)

      val elapsed = (System.nanoTime() - start) / 1e9

      println(f"Aggregation time: $elapsed%.3f seconds")

      input.unpersist(blocking = true)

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
        .csv(s"$root/daily_gpv_reference.csv")

      val actual = spark.read.parquet(output)
        .drop("net_gpv_minor")

      val mismatches = actual.exceptAll(reference)
        .union(reference.exceptAll(actual))
        .count()

      println(s"Daily merchant groups: ${actual.count()}")
      println(s"Mismatched rows: $mismatches")

      require(mismatches == 0L)

    } finally {
      spark.stop()
    }
  }
}
