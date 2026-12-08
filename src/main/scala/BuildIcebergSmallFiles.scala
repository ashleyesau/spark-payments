

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object BuildIcebergSmallFiles {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("EXP-016 Small Files")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.adaptive.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val table = "lab.compaction.payments"

    try {
      val source = spark.read
        .parquet("data/scale/1m/silver/enriched_payments")

      require(source.count() == 1000000L)

      spark.sql("CREATE NAMESPACE lab.compaction")

      val start = System.nanoTime()

      source.repartition(64)
        .writeTo(table)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .tableProperty("write.parquet.compression-codec", "snappy")
        .tableProperty("write.distribution-mode", "none")
        .tableProperty("write.target-file-size-bytes", "33554432")
        .create()

      val elapsed = (System.nanoTime() - start) / 1e9

      println(s"Application: ${spark.sparkContext.applicationId}")
      println(f"Setup time: $elapsed%.3f seconds")

      val actual = spark.table(table)
      val rows = actual.count()
      val mismatches = actual.exceptAll(source).count()

      require(rows == 1000000L)
      require(mismatches == 0L)

      println(s"Rows: $rows")
      println(s"Mismatches: $mismatches")

      val stats = spark.table(s"$table.files")
        .agg(
          count("*").as("files"),
          sum("record_count").as("records"),
          sum("file_size_in_bytes").as("bytes"),
          min("file_size_in_bytes").as("min_file_bytes"),
          max("file_size_in_bytes").as("max_file_bytes"),
          avg("file_size_in_bytes").as("avg_file_bytes")
        )

      stats.show(false)

      val summary = stats.first()

      require(summary.getAs[Long]("files") == 64L)
      require(summary.getAs[Long]("records") == 1000000L)

      spark.table(s"$table.snapshots")
        .select("snapshot_id", "operation")
        .show(false)

    } finally {
      spark.stop()
    }
  }
}
