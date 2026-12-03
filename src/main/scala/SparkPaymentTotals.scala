import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, count, sum}

object SparkPaymentTotals {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Payment Totals")
      .getOrCreate()

    try {
      val schema = "transaction_id STRING, merchant_id STRING, amount_minor BIGINT, status STRING, event_type STRING, created_at STRING"

      val payments = spark.read
        .schema(schema)
        .option("header", "true")
        .option("mode", "FAILFAST")
        .csv("data/payments.csv")

      val completed = payments.filter(
        (col("status") === "completed") &&
        (col("event_type") === "payment")
      )

      val totals = completed
        .groupBy("merchant_id")
        .agg(
          count("*").as("payment_count"),
          sum("amount_minor").as("total_amount_minor")
        )

      val reference = spark.read
        .schema("merchant_id STRING, payment_count BIGINT, total_amount_minor BIGINT")
        .option("header", "true")
        .option("mode", "FAILFAST")
        .csv("data/payments_reference.csv")

      val differences = totals.exceptAll(reference)
        .union(reference.exceptAll(totals))

      val mismatchCount = differences.count()

      println(s"Mismatched rows: $mismatchCount")

      require(mismatchCount == 0L, "Results differ from PostgreSQL")

    } finally {
      spark.stop()
    }
  }
}
