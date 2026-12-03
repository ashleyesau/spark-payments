import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object BuildDailyGpv {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Daily Merchant GPV")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val root = args.lift(1).getOrElse("data")
      val outputPath = args.headOption
        .getOrElse(s"$root/marts/merchant_daily_gpv")

      val start = System.nanoTime()

      val payments = spark.read
        .parquet(s"$root/silver/enriched_payments")

      val completed = col("is_gpv")
      val refund = col("event_type") === "refund"
      val chargeback = col("event_type") === "chargeback"

      val daily = payments
        .groupBy("merchant_id", "event_date")
        .agg(
          count("*").as("txn_count"),
          count(when(completed, 1)).as("completed_payment_count"),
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
        .csv(s"$root/daily_gpv_reference.csv")

      val actual = spark.read.parquet(outputPath)
        .drop("net_gpv_minor")

      val mismatches = actual.exceptAll(reference)
        .union(reference.exceptAll(actual))
        .count()

      println(s"Daily merchant groups: ${actual.count()}")
      println(s"Mismatched rows: $mismatches")

      require(mismatches == 0L, "Results differ from PostgreSQL")

    } finally {
      spark.stop()
    }
  }
}
