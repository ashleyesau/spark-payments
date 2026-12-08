

import org.apache.spark.sql.SparkSession
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import scala.collection.JavaConverters._
import java.util.Locale

object BuildIcebergCompression {
  def main(args: Array[String]): Unit = {
    require(args.length == 2, "Usage: codec run_number")

    val codec = args(0)
    val run = args(1).toInt

    require(Set("uncompressed", "snappy", "zstd").contains(codec))
    require(run > 0)

    val table = s"lab.compression.${codec}_r$run"
    val expectedRows = 1000000L

    val spark = SparkSession.builder()
      .appName(s"EXP-015 Write $codec Run $run")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.adaptive.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val source = spark.read
        .parquet("data/scale/1m/silver/enriched_payments")
        .coalesce(2)

      require(source.count() == expectedRows)

      spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.compression")

      val start = System.nanoTime()

      source.writeTo(table)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .tableProperty("write.parquet.compression-codec", codec)
        .tableProperty("write.distribution-mode", "hash")
        .create()

      val elapsed = (System.nanoTime() - start) / 1e9

      println(s"Application: ${spark.sparkContext.applicationId}")
      println(s"Table: $table")
      println(f"Write time: $elapsed%.3f seconds")

      val actual = spark.table(table)
      val rows = actual.count()

      require(rows == expectedRows)
      require(actual.schema.map(f => (f.name, f.dataType)) ==
        source.schema.map(f => (f.name, f.dataType)))

      val mismatches = actual.exceptAll(source).count()
      require(mismatches == 0L)

      println(s"Rows: $rows")
      println(s"Mismatches: $mismatches")

      val files = spark.table(s"$table.files")
        .select(
          "file_path",
          "file_format",
          "record_count",
          "file_size_in_bytes"
        )
        .collect()

      require(files.length == 2)
      require(files.map(_.getAs[Long]("record_count")).sum ==
        expectedRows)

      val conf = spark.sparkContext.hadoopConfiguration
      val expectedCodec = codec.toUpperCase(Locale.ROOT)

      files.foreach { file =>
        require(file.getAs[String]("file_format") == "PARQUET")

        val path = new Path(file.getAs[String]("file_path"))
        val bytes = file.getAs[Long]("file_size_in_bytes")

        require(path.getFileSystem(conf).getFileStatus(path)
          .getLen == bytes)

        val reader = ParquetFileReader.open(
          HadoopInputFile.fromPath(path, conf)
        )

        try {
          val blocks = reader.getFooter.getBlocks.asScala

          val codecs = blocks.flatMap(
            _.getColumns.asScala.map(_.getCodec.name())
          ).toSet

          require(codecs == Set(expectedCodec))
          require(blocks.map(_.getRowCount).sum ==
            file.getAs[Long]("record_count"))

          println(s"File: ${path.getName}")
          println(s"  Bytes: $bytes")
          println(s"  Row groups: ${blocks.size}")
          println(s"  Rows per group: ${blocks.map(_.getRowCount).mkString(", ")}")
          println(s"  Actual codecs: ${codecs.mkString(",")}")

        } finally {
          reader.close()
        }
      }

      val totalBytes = files.map(
        _.getAs[Long]("file_size_in_bytes")
      ).sum

      println(s"Total files: ${files.length}")
      println(s"Total bytes: $totalBytes")

      val snapshots = spark.table(s"$table.snapshots")
      require(snapshots.count() == 1L)

      snapshots.select("snapshot_id", "operation").show(false)

    } finally {
      spark.stop()
    }
  }
}
