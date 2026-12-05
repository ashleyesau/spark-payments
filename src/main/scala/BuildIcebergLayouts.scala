import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object BuildIcebergLayouts {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Build Iceberg Layouts")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.adaptive.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val source = spark.read
        .parquet("data/scale/1m/silver/enriched_payments")
        .coalesce(2)

      require(source.count() == 1000000L)

      spark.sql("CREATE NAMESPACE lab.layout")

      def build(table: String, partitioned: Boolean): Unit = {
        val start = System.nanoTime()

        val writer = source.writeTo(table)
          .using("iceberg")
          .tableProperty("format-version", "2")
          .tableProperty("write.format.default", "parquet")
          .tableProperty("write.parquet.compression-codec", "snappy")
          .tableProperty("write.distribution-mode", "hash")

        if (partitioned) {
          writer.partitionedBy(col("event_date")).create()
        } else {
          writer.create()
        }

        val elapsed = (System.nanoTime() - start) / 1e9

        println(s"Table: $table")
        println(f"Write time: $elapsed%.3f seconds")

        val actual = spark.table(table)
        val rows = actual.count()

        require(rows == 1000000L)

        val mismatches = actual.exceptAll(source).count()
        require(mismatches == 0L)

        println(s"Rows: $rows")
        println(s"Mismatches: $mismatches")

        spark.table(s"$table.files")
          .agg(
            count("*").as("files"),
            sum("record_count").as("records"),
            sum("file_size_in_bytes").as("bytes"),
            min("file_size_in_bytes").as("min_file_bytes"),
            max("file_size_in_bytes").as("max_file_bytes")
          )
          .show(false)

        val snapshots = spark.table(s"$table.snapshots")
        require(snapshots.count() == 1L)

        snapshots
          .select("snapshot_id", "operation")
          .show(false)
      }

      build("lab.layout.unpartitioned", false)
      build("lab.layout.date_partitioned", true)

    } finally {
      spark.stop()
    }
  }
}
