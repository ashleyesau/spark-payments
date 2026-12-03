import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object BenchmarkSaltedEnrichment {
  def main(args: Array[String]): Unit = {

    val root = "data/skew/1m"
    val output = args(0)
    val hotMerchant = "0930dc0a-d5aa-4b7b-b869-ec43100b995c"
    val buckets = 8

    val spark = SparkSession.builder()
      .appName("Enrichment Benchmark: salted merge")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "200")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val start = System.nanoTime()

      val payments = spark.read
        .parquet(s"$root/bronze/merchant_transactions")
        .withColumn(
          "event_date",
          to_date(from_utc_timestamp(
            col("created_at"), "Africa/Johannesburg"
          ))
        )
        .withColumn(
          "salt",
          when(
            col("merchant_id") === hotMerchant,
            pmod(xxhash64(col("transaction_id")),
              lit(buckets.toLong))
          ).otherwise(lit(0L))
        )
        .alias("p")

      val merchants = spark.read
        .parquet(s"$root/silver/merchant_history")
        .withColumn("from_date", to_date(col("valid_from")))
        .withColumn("to_date", to_date(col("valid_to")))
        .withColumn(
          "salt",
          explode(
            when(
              col("merchant_id") === hotMerchant,
              sequence(lit(0L), lit((buckets - 1).toLong))
            ).otherwise(array(lit(0L)))
          )
        )
        .hint("MERGE")
        .alias("m")

      val enriched = payments.join(
        merchants,
        col("p.merchant_id") === col("m.merchant_id") &&
        col("p.salt") === col("m.salt") &&
        col("p.event_date") >= col("m.from_date") &&
        (col("m.to_date").isNull ||
          col("p.event_date") < col("m.to_date")),
        "left"
      ).select(
        col("p.transaction_id"),
        col("p.merchant_id"),
        col("p.amount_minor"),
        col("p.status"),
        col("p.event_type"),
        col("p.created_at"),
        col("p.event_date"),
        col("m.archetype"),
        col("m.province"),
        col("m.merchant_state"),
        col("m.risk_score").as("merchant_risk_score"),
        col("m.valid_from").as("merchant_valid_from"),
        (col("p.status") === "completed" &&
          col("p.event_type") === "payment").as("is_gpv")
      )

      enriched.write
        .mode("errorifexists")
        .parquet(output)

      val elapsed = (System.nanoTime() - start) / 1e9

      println(f"Execution time: $elapsed%.3f seconds")

      val actual = spark.read.parquet(output)
      val reference = spark.read.parquet(
        s"$root/silver/enriched_payments"
      )

      require(actual.schema == reference.schema,
        "Schema mismatch")

      val rows = actual.count()
      require(rows == 1000000L)
      require(rows == reference.count())

      val mismatches = actual.exceptAll(reference).count()

      println(s"Enriched transactions: $rows")
      println(s"Mismatched rows: $mismatches")

      require(mismatches == 0)

    } finally {
      spark.stop()
    }
  }
}
