import org.apache.spark.sql.{DataFrame, SparkSession}
import java.nio.file.{Files, Paths}
import java.net.URI

object PrepareStorageFormats {

  def main(args: Array[String]): Unit = {
    require(args.length == 1)

    val root = args(0)
    require(!Files.exists(Paths.get(root)))

    val spark = SparkSession.builder()
      .appName("Prepare Storage Formats")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val source = spark.read.parquet(
        "data/scale/1m/silver/enriched_payments"
      )

      val expectedCount = source.count()
      require(expectedCount == 1000000L)

      val timestampFormat =
        "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"

      val input = source.coalesce(2)

      input.write
        .option("compression", "none")
        .option("timestampFormat", timestampFormat)
        .option("ignoreNullFields", "false")
        .json(s"$root/ndjson")

      input.write
        .option("compression", "uncompressed")
        .parquet(s"$root/parquet")

      val json = spark.read
        .schema(source.schema)
        .option("mode", "FAILFAST")
        .option("timestampFormat", timestampFormat)
        .json(s"$root/ndjson")

      val parquet = spark.read.parquet(s"$root/parquet")

      def validate(name: String, actual: DataFrame): Unit = {
        val count = actual.count()
        require(count == expectedCount)

        val mismatches = actual.exceptAll(source).count()
        require(mismatches == 0)

        val files = actual.inputFiles
        val bytes = files.map { path =>
          Files.size(Paths.get(URI.create(path)))
        }.sum

        println(s"$name rows: $count")
        println(s"$name mismatches: $mismatches")
        println(s"$name files: ${files.length}")
        println(s"$name bytes: $bytes")
      }

      validate("NDJSON", json)
      validate("Parquet", parquet)

    } finally {
      spark.stop()
    }
  }
}
