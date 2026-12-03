import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object BuildEnrichedPayments {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Transaction Enrichment")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    try {
      val root = args.headOption.getOrElse("data")
      val expectedRows = args.lift(1).map(_.toLong).getOrElse(100000L)
      val expectedHistory = args.lift(2).map(_.toLong).getOrElse(746L)

      val payments = spark.read
        .parquet(s"$root/bronze/merchant_transactions")
        .withColumn("event_date",
          to_date(from_utc_timestamp(col("created_at"), "Africa/Johannesburg"))
        )

      val merchants = spark.read
        .parquet(s"$root/silver/merchant_history")
        .withColumn("from_date", to_date(col("valid_from")))
        .withColumn("to_date", to_date(col("valid_to")))

      val history = Window
        .partitionBy("merchant_id")
        .orderBy("from_date")

      val invalidIntervals = merchants
        .withColumn("next_from", lead(col("from_date"), 1).over(history))
        .filter(
          col("merchant_id").isNull ||
          col("from_date").isNull ||
          !col("to_date").eqNullSafe(col("next_from")) ||
          (col("to_date").isNotNull && col("to_date") <= col("from_date"))
        )
        .count()

      require(merchants.count() == expectedHistory, "Unexpected history count")
      require(invalidIntervals == 0L, "Invalid history intervals")

      val enriched = payments.alias("p")
        .join(
          merchants.alias("m"),
          (col("p.merchant_id") === col("m.merchant_id")) &&
          (col("p.event_date") >= col("m.from_date")) &&
          (
            col("m.to_date").isNull ||
            (col("p.event_date") < col("m.to_date"))
          ),
          "left"
        )
        .select(
          col("p.*"),
          col("m.archetype"),
          col("m.province"),
          col("m.merchant_state"),
          col("m.risk_score").as("merchant_risk_score"),
          col("m.valid_from").as("merchant_valid_from")
        )
        .withColumn("is_gpv",
          (col("status") === "completed") &&
          (col("event_type") === "payment")
        )

      val rowCount = enriched.count()
      val uniqueCount = enriched.select("transaction_id").distinct().count()
      val unmatched = enriched.filter(col("merchant_valid_from").isNull).count()

      println(s"Enriched transactions: $rowCount")
      println(s"Unique transactions: $uniqueCount")
      println(s"Unmatched transactions: $unmatched")

      require(rowCount == expectedRows, "Unexpected row count")
      require(uniqueCount == expectedRows, "Duplicate transactions")

      enriched.write.parquet(s"$root/silver/enriched_payments")

    } finally {
      spark.stop()
    }
  }
}
