import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object BenchmarkEnrichment {
  def main(args: Array[String]): Unit = {
    require(args.length == 3, "Provide root, strategy and output path")

    val root = args(0)
    val strategy = args(1)
    val outputPath = args(2)

    val spark = SparkSession.builder()
      .appName(s"Enrichment Benchmark: $strategy")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "200")
    spark.conf.set("spark.sql.adaptive.enabled", "true")

    try {
      val start = System.nanoTime()

      val payments = spark.read
        .parquet(s"$root/bronze/merchant_transactions")
        .withColumn("event_date",
          to_date(from_utc_timestamp(col("created_at"), "Africa/Johannesburg"))
        )

      val merchants = spark.read
        .parquet(s"$root/silver/merchant_history")
        .withColumn("from_date", to_date(col("valid_from")))
        .withColumn("to_date", to_date(col("valid_to")))

      val merchantLookup = strategy match {
        case "broadcast" => broadcast(merchants)
        case "merge" => merchants.hint("MERGE")
        case _ => throw new IllegalArgumentException("Unknown join strategy")
      }

      val enriched = payments.alias("p")
        .join(
          merchantLookup.alias("m"),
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

      enriched.write.parquet(outputPath)

      val elapsed = (System.nanoTime() - start) / 1e9

      println(s"Join strategy: $strategy")
      println(f"Execution time: $elapsed%.3f seconds")

      val actual = spark.read.parquet(outputPath)

      val reference = spark.read
        .parquet(s"$root/silver/enriched_payments")

      val actualCount = actual.count()
      val referenceCount = reference.count()

      require(actual.schema == reference.schema, "Schema mismatch")
      require(actualCount == referenceCount, "Row count mismatch")

      val mismatches = actual.exceptAll(reference).count()

      println(s"Enriched transactions: $actualCount")
      println(s"Mismatched rows: $mismatches")

      require(mismatches == 0L, "Output validation failed")

    } finally {
      spark.stop()
    }
  }
}
