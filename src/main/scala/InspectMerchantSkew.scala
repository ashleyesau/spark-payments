import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object InspectMerchantSkew {
  def main(args: Array[String]): Unit = {

    val root = args(0)

    val spark = SparkSession.builder()
      .appName("Inspect Merchant Skew")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val payments = spark.read.parquet(
        s"$root/bronze/merchant_transactions"
      )

      val total = payments.count()

      val merchantCounts = payments
        .groupBy("merchant_id")
        .count()

      println(s"\nTotal transactions: $total")

      println("\nTop 10 merchants:")

      merchantCounts
        .withColumn(
          "share_pct",
          round(col("count") / lit(total) * 100, 4)
        )
        .orderBy(desc("count"), col("merchant_id"))
        .show(10, false)

      println("\nMerchant distribution:")

      merchantCounts
        .agg(
          count("*").as("merchants"),
          min("count").as("min_transactions"),
          expr("percentile_approx(count, 0.5)")
            .as("median_transactions"),
          max("count").as("max_transactions")
        )
        .show(false)

    } finally {
      spark.stop()
    }
  }
}
