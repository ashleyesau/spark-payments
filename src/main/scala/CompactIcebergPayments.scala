

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.hadoop.fs.Path

object CompactIcebergPayments {
  def main(args: Array[String]): Unit = {
    require(args.length == 1)

    val oldSnapshot = args(0).toLong
    val table = "lab.compaction.payments"

    val spark = SparkSession.builder()
      .appName("EXP-016 Compact Payments")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.adaptive.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val snapshotsBefore = spark.table(s"$table.snapshots")
        .select("snapshot_id")
        .collect()

      require(snapshotsBefore.length == 1)
      require(snapshotsBefore.head.getLong(0) == oldSnapshot)

      val oldPaths = spark.table(s"$table.files")
        .select("file_path")
        .collect()
        .map(_.getString(0))

      require(oldPaths.length == 64)

      val start = System.nanoTime()

      val result = spark.sql("""
        CALL lab.system.rewrite_data_files(
          table => 'compaction.payments',
          strategy => 'binpack',
          options => map(
            'rewrite-all', 'true',
            'target-file-size-bytes', '33554432',
            'max-concurrent-file-group-rewrites', '1',
            'partial-progress.enabled', 'false'
          )
        )
      """)

      val rewriteResults = result.collect()

      val elapsed = (System.nanoTime() - start) / 1e9

      println(s"Application: ${spark.sparkContext.applicationId}")
      println(f"Compaction time: $elapsed%.3f seconds")

      println(result.columns.mkString(" | "))
      rewriteResults.foreach(row =>
        println(row.mkString(" | "))
      )

      spark.catalog.refreshTable(table)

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
      val newFileCount = summary.getAs[Long]("files")

      require(newFileCount > 0L && newFileCount < 64L)
      require(summary.getAs[Long]("records") == 1000000L)

      val source = spark.read.parquet(
        "data/scale/1m/silver/enriched_payments"
      )

      require(source.count() == 1000000L)

      def verify(label: String, actual: DataFrame): Unit = {
        require(actual.count() == 1000000L)

        val mismatches = actual.exceptAll(source).count()

        println(s"$label mismatches: $mismatches")
        require(mismatches == 0L)
      }

      verify("Compacted table", spark.table(table))

      val historical = spark.read
        .option("snapshot-id", oldSnapshot.toString)
        .table(table)

      verify("Original snapshot", historical)

      val conf = spark.sparkContext.hadoopConfiguration

      val retained = oldPaths.count { file =>
        val path = new Path(file)
        path.getFileSystem(conf).exists(path)
      }

      println(s"Original files retained: $retained")
      require(retained == 64)

      val snapshots = spark.table(s"$table.snapshots")

      require(snapshots.count() == 2L)

      val latest = snapshots
        .filter(col("snapshot_id") =!= oldSnapshot)
        .select("snapshot_id", "parent_id", "operation")
        .first()

      require(latest.getLong(1) == oldSnapshot)

      println(s"Compacted snapshot: ${latest.getLong(0)}")

      snapshots
        .select("snapshot_id", "parent_id", "operation")
        .show(false)

      println("Compaction validations passed.")

    } finally {
      spark.stop()
    }
  }
}
