import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object BenchmarkCaching {

  def main(args: Array[String]): Unit = {

    require(args.length == 3,
      "Usage: BenchmarkCaching <cached|uncached> <output> <root>")

    val mode = args(0)
    val output = args(1)
    val root = args(2)

    require(mode == "cached" || mode == "uncached")

    val spark = SparkSession.builder()
      .appName(s"Caching Benchmark - $mode")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val daily = spark.read
        .parquet(s"$root/silver/enriched_payments")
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

      for (action <- 1 to 2) {

        val start = System.nanoTime()

        if (mode == "cached" && action == 1) {
          daily.persist(StorageLevel.MEMORY_AND_DISK)
        }

        daily.write.parquet(s"$output/action-$action")

        val elapsed = (System.nanoTime() - start) / 1e9

        println(f"Action $action%d execution time: $elapsed%.3f seconds")

        spark.sparkContext.getRDDStorageInfo.foreach { info =>
          println(s"Cached partitions: ${info.numCachedPartitions}")
          println(s"Cached memory bytes: ${info.memSize}")
          println(s"Cached disk bytes: ${info.diskSize}")
        }
      }

      if (mode == "cached") {
        daily.unpersist(blocking = true)
      }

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

      for (action <- 1 to 2) {

        val actual = spark.read
          .parquet(s"$output/action-$action")
          .drop("net_gpv_minor")

        val mismatches = actual.exceptAll(reference)
          .union(reference.exceptAll(actual))
          .count()

        println(s"Action $action mismatches: $mismatches")

        require(mismatches == 0L)
      }

    } finally {
      spark.stop()
    }
  }
}
