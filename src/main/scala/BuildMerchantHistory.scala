import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object BuildMerchantHistory {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Merchant History")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    try {
      val root = args.headOption.getOrElse("data")
      val expectedRows = args.lift(1).map(_.toLong).getOrElse(38595L)

      val schema = """
        merchant_id STRING,
        archetype STRING,
        province STRING,
        is_metro STRING,
        onboarded_at STRING,
        first_transaction_at STRING,
        merchant_state STRING,
        risk_score INT,
        loan_count INT,
        has_active_loan STRING,
        snapshot_at STRING
      """

      val snapshots = spark.read
        .schema(schema)
        .option("header", "true")
        .option("mode", "FAILFAST")
        .csv(s"$root/merchants.csv")
        .withColumn("snapshot_at", to_timestamp(col("snapshot_at")))
        .withColumn("onboarded_at", to_timestamp(col("onboarded_at")))
        .withColumn("first_transaction_at", to_timestamp(col("first_transaction_at")))
        .withColumn("is_metro", col("is_metro").cast("boolean"))
        .withColumn("has_active_loan", col("has_active_loan").cast("boolean"))

      val history = Window
        .partitionBy("merchant_id")
        .orderBy("snapshot_at")

      val tracked = Seq(
        "archetype",
        "province",
        "is_metro",
        "onboarded_at",
        "first_transaction_at",
        "merchant_state",
        "risk_score",
        "loan_count",
        "has_active_loan"
      )

      val changed = tracked.map(name =>
        !col(name).eqNullSafe(lag(col(name), 1).over(history))
      ).reduce(_ || _)

      val transitions = snapshots
        .withColumn("changed",
          changed || (row_number().over(history) === 1)
        )
        .filter(col("changed"))
        .drop("changed")

      val scd = transitions
        .withColumn("valid_from", col("snapshot_at"))
        .withColumn("valid_to", lead(col("snapshot_at"), 1).over(history))
        .drop("snapshot_at")

      val snapshotCount = snapshots.count()

      require(snapshotCount == expectedRows, "Unexpected snapshot count")

      println(s"Original snapshots: $snapshotCount")
      println(s"SCD records: ${scd.count()}")

      scd.write.parquet(s"$root/silver/merchant_history")

    } finally {
      spark.stop()
    }
  }
}
