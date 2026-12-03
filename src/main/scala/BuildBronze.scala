import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, to_timestamp}

object BuildBronze {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Build Bronze")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    try {
      val schema = "transaction_id STRING, merchant_id STRING, amount_minor BIGINT, status STRING, event_type STRING, created_at STRING"

      val payments = spark.read
        .schema(schema)
        .option("header", "true")
        .option("mode", "FAILFAST")
        .csv("data/payments.csv")

      val bronze = payments.withColumn(
        "created_at", to_timestamp(col("created_at"))
      )

      val rowCount = bronze.count()

      val invalidCount = bronze.filter(
        col("transaction_id").isNull ||
        col("merchant_id").isNull ||
        col("amount_minor").isNull ||
        col("status").isNull ||
        col("event_type").isNull ||
        col("amount_minor") <= 0 ||
        col("created_at").isNull
      ).count()

      val duplicateCount = bronze
        .groupBy("transaction_id")
        .count()
        .filter(col("count") > 1)
        .count()

      println(s"Input rows: $rowCount")
      println(s"Invalid rows: $invalidCount")
      println(s"Duplicate transaction IDs: $duplicateCount")

      require(rowCount == 100000L, "Unexpected row count")
      require(invalidCount == 0L, "Invalid transactions found")
      require(duplicateCount == 0L, "Duplicate IDs found")

      bronze.write.parquet("data/bronze/merchant_transactions")

      println("Bronze dataset created successfully")

    } finally {
      spark.stop()
    }
  }
}
