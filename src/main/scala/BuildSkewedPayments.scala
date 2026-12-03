import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import java.nio.file.{Files, Paths}

object BuildSkewedPayments {
  def main(args: Array[String]): Unit = {

    val source = "data/scale/1m"
    val target = "data/skew/1m"

    require(!Files.exists(Paths.get(target)),
      "Target dataset already exists")

    val spark = SparkSession.builder()
      .appName("Build Skewed Payments")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val payments = spark.read.parquet(
        s"$source/bronze/merchant_transactions"
      )

      val history = spark.read.parquet(
        s"$source/silver/merchant_history"
      )

      val dates = payments.select(
        to_date(from_utc_timestamp(
          col("created_at"), "Africa/Johannesburg"
        )).as("event_date")
      ).distinct()

      val earliestDate = dates
        .agg(min("event_date"))
        .first()
        .getDate(0)

      // Select a merchant with history spanning the dataset.
      val candidates = history
        .groupBy("merchant_id")
        .agg(
          min(to_date(col("valid_from"))).as("first_date"),
          max(when(col("valid_to").isNull, 1)
            .otherwise(0)).as("open_ended")
        )
        .filter(
          col("first_date") <= lit(earliestDate) &&
          col("open_ended") === 1
        )
        .orderBy("merchant_id")
        .select("merchant_id")
        .take(1)

      require(candidates.nonEmpty, "No eligible merchant")

      val hotMerchant = candidates(0).getString(0)

      // Verify exactly one history match per transaction date.
      val hotHistory = history
        .filter(col("merchant_id") === hotMerchant)
        .alias("h")

      val invalidDates = dates.alias("d")
        .join(
          broadcast(hotHistory),
          col("d.event_date") >= to_date(col("h.valid_from")) &&
          (col("h.valid_to").isNull ||
            col("d.event_date") < to_date(col("h.valid_to"))),
          "left"
        )
        .groupBy(col("d.event_date"))
        .agg(count(col("h.merchant_id")).as("matches"))
        .filter(col("matches") =!= 1)
        .count()

      require(invalidDates == 0, "Invalid history coverage")

      // Deterministically reassign roughly 70% of transactions.
      val skewed = payments.withColumn(
        "merchant_id",
        when(
          pmod(xxhash64(col("transaction_id")), lit(100L)) < 70L,
          lit(hotMerchant)
        ).otherwise(col("merchant_id"))
      )

      skewed.repartition(8, col("transaction_id"))
        .write
        .mode("errorifexists")
        .parquet(s"$target/bronze/merchant_transactions")

      history.write
        .mode("errorifexists")
        .parquet(s"$target/silver/merchant_history")

      // Read back and validate the saved fixture.
      val saved = spark.read.parquet(
        s"$target/bronze/merchant_transactions"
      )

      val total = saved.count()
      val uniqueIds = saved
        .select("transaction_id").distinct().count()

      val hotCount = saved
        .filter(col("merchant_id") === hotMerchant)
        .count()

      val mismatches = saved.drop("merchant_id")
        .exceptAll(payments.drop("merchant_id"))
        .count()

      require(total == 1000000L)
      require(uniqueIds == total)
      require(mismatches == 0)

      println(s"\nHot merchant: $hotMerchant")
      println(s"Total transactions: $total")
      println(s"Unique transactions: $uniqueIds")
      println(s"Invalid history dates: $invalidDates")
      println(s"Hot merchant transactions: $hotCount")
      println(f"Hot merchant share: ${hotCount * 100.0 / total}%.2f%%")
      println(s"Non-merchant field mismatches: $mismatches")
      println("Skewed fixture validated successfully")

    } finally {
      spark.stop()
    }
  }
}
