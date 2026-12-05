import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object BenchmarkStorageFormats {
  def main(args: Array[String]): Unit = {
    require(args.length == 3)

    val format = args(0)
    val root = args(1)
    val outputPath = args(2)

    require(Set("ndjson", "parquet").contains(format))

    val spark = SparkSession.builder()
      .appName(s"Storage Benchmark - $format")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val schema = spark.read
        .parquet("data/scale/1m/silver/enriched_payments")
        .schema

      val start = System.nanoTime()

      val payments = format match {
        case "ndjson" =>
          spark.read
            .schema(schema)
            .option("mode", "FAILFAST")
            .option("timestampFormat",
              "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX")
            .json(s"$root/ndjson")

        case "parquet" =>
          spark.read
            .schema(schema)
            .parquet(s"$root/parquet")
      }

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

      daily.write.parquet(outputPath)

      val elapsed = (System.nanoTime() - start) / 1e9

      println(s"Format: $format")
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

      val actual = spark.read.parquet(outputPath)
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
