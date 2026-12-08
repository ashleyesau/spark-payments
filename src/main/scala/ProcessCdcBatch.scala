import java.nio.file.{Files, Path, Paths}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object ProcessCdcBatch {

  val table = "lab.cdc.event_history"

  val effectColumns = Seq(
    "source_xid", "position", "size", "table_name",
    "op", "business_key", "before_image", "after_image"
  )

  def hex(bytes: Array[Byte]): String =
    bytes.map(b => f"${b & 0xff}%02x").mkString

  def hash(text: String): String =
    hex(
      MessageDigest.getInstance("SHA-256")
        .digest(text.getBytes(StandardCharsets.UTF_8))
    )

  def fileHash(path: Path): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val input = Files.newInputStream(path)

    try {
      val buffer = new Array[Byte](8192)
      var n = input.read(buffer)

      while (n != -1) {
        digest.update(buffer, 0, n)
        n = input.read(buffer)
      }

      hex(digest.digest())
    } finally {
      input.close()
    }
  }

  def main(args: Array[String]): Unit = {

    require(args.length == 2, "Expected batch path and mode")

    val directory = Paths.get(args(0))
    val mode = args(1)

    require(
      Set("normal", "fail-before", "fail-after").contains(mode)
    )

    val m = ReconcileCdcFixture.mapper()

    val manifest = m.readTree(
      Files.readAllBytes(directory.resolve("manifest.json"))
    )

    val id = ReconcileCdcFixture.string(manifest, "batch_id")

    val start = ReconcileCdcFixture.number(
      manifest, "start_lsn_inclusive"
    )

    val end = ReconcileCdcFixture.number(
      manifest, "end_lsn_exclusive"
    )

    val expectedCount = ReconcileCdcFixture.number(
      manifest, "expected_count"
    )

    val sourceHash = ReconcileCdcFixture.string(
      manifest, "source_sha256"
    )

    val decodedHash = ReconcileCdcFixture.string(
      manifest, "decoded_sha256"
    )

    require(
      ReconcileCdcFixture.string(manifest, "generation")
        == "spark_phase07"
    )

    require(id == hash(s"spark_phase07/v1/$start/$end"))

    val (expectedEnd, expectedRows, priorRows) =
      start match {
        case 21532899544L => (21532904128L, 3L, 0L)
        case 21532904128L => (21532905817L, 4L, 3L)
        case _ => throw new IllegalArgumentException(
          "Unknown batch boundary"
        )
      }

    require(end == expectedEnd)
    require(expectedCount == expectedRows)

    val sourcePath = directory.resolve("source-effects.ndjson")
    val decodedPath = directory.resolve("decoded.ndjson.gz")

    require(fileHash(sourcePath) == sourceHash)
    require(fileHash(decodedPath) == decodedHash)

    val spark = SparkSession.builder()
      .appName("ProcessCdcBatch")
      .getOrCreate()

    import spark.implicits._

    try {
      val source = spark.read
        .textFile(sourcePath.toString)
        .mapPartitions { lines =>
          val parser = ReconcileCdcFixture.mapper()
          lines.map(line =>
            ReconcileCdcFixture.parseSource(parser, line)
          )
        }
        .toDF()

      val decoded = spark.read
        .textFile(decodedPath.toString)
        .mapPartitions { lines =>
          val parser = ReconcileCdcFixture.mapper()
          lines.map(line =>
            ReconcileCdcFixture.parseDecoded(parser, line)
          )
        }
        .toDF()
        .cache()

      require(source.count() == expectedCount)
      require(decoded.count() == expectedCount)

      require(
        decoded.filter(
          col("commit_lsn") < start ||
          col("commit_lsn") >= end
        ).count() == 0,
        "Event outside batch boundary"
      )

      val mismatchCount = VerifyLoanHistory.mismatches(
        source.select(effectColumns.map(col): _*),
        decoded.select(effectColumns.map(col): _*)
      )

      require(mismatchCount == 0, "Source reconciliation failed")

      require(
        ReconcileCdcFixture.duplicateGroups(
          decoded, "commit_lsn", "position"
        ) == 0
      )

      require(
        ReconcileCdcFixture.duplicateGroups(
          decoded, "source_xid", "position"
        ) == 0
      )

      require(
        ReconcileCdcFixture.incompleteTransactions(decoded) == 0
      )

      val mapping = decoded
        .select("source_xid", "commit_lsn")
        .distinct()

      require(
        mapping.count() ==
          mapping.select("source_xid").distinct().count()
      )

      require(
        mapping.count() ==
          mapping.select("commit_lsn").distinct().count()
      )

      val orderedLsns = source
        .select("source_xid", "tx_order")
        .distinct()
        .join(mapping, Seq("source_xid"))
        .orderBy("tx_order")
        .select("commit_lsn")
        .as[Long]
        .collect()

      require(
        orderedLsns.sliding(2).forall(
          pair => pair.length < 2 || pair(0) < pair(1)
        )
      )

      println("Batch source reconciliation passed")

      spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.cdc")

      spark.sql(s"""
        CREATE TABLE IF NOT EXISTS $table (
          commit_lsn BIGINT,
          position BIGINT,
          source_xid BIGINT,
          size BIGINT,
          table_name STRING,
          op STRING,
          business_key STRING,
          before_image STRING,
          after_image STRING,
          batch_id STRING
        )
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')
      """)

      val incoming = decoded.select(
        "commit_lsn", "position", "source_xid", "size",
        "table_name", "op", "business_key",
        "before_image", "after_image"
      ).withColumn("batch_id", lit(id))

      def withinBatch(df: DataFrame): DataFrame =
        df.filter(
          col("commit_lsn") >= start &&
          col("commit_lsn") < end
        )

      def snapshotIds(): Set[Long] =
        spark.table(s"$table.snapshots")
          .select("snapshot_id")
          .as[Long]
          .collect()
          .toSet

      val before = spark.table(table)
      val beforeRows = before.count()
      val beforeSnapshots = snapshotIds()

      val existing = withinBatch(before)
      val existingCount = existing.count()

      require(
        before.filter(col("commit_lsn") < start).count()
          == priorRows,
        "Previous batch missing or incomplete"
      )

      println(s"Batch ID: $id")
      println(s"Rows before: $beforeRows")
      println(s"Snapshots before: ${beforeSnapshots.size}")

      var appended = 0L

      if (existingCount == 0) {

        require(
          beforeRows == priorRows,
          "Unexpected existing or future history"
        )

        if (mode == "fail-before") {
          throw new IllegalStateException(
            "INJECTED FAILURE BEFORE APPEND"
          )
        }

        incoming.writeTo(table)
          .option("snapshot-property.lab.batch-id", id)
          .option("snapshot-property.lab.source-sha256", sourceHash)
          .option("snapshot-property.lab.decoded-sha256", decodedHash)
          .option("snapshot-property.lab.start-lsn", start.toString)
          .option("snapshot-property.lab.end-lsn", end.toString)
          .append()

        appended = expectedCount

        println("Iceberg append returned successfully")

        if (mode == "fail-after") {
          throw new IllegalStateException(
            "INJECTED FAILURE AFTER APPEND"
          )
        }

      } else {

        require(mode == "normal")
        require(existingCount == expectedCount)

        require(
          VerifyLoanHistory.mismatches(existing, incoming) == 0,
          "Existing batch conflicts with incoming payload"
        )

        println("Existing batch matches exactly; no append")
      }

      spark.catalog.refreshTable(table)

      val after = spark.table(table)
      val afterRows = after.count()
      val afterSnapshots = snapshotIds()

      val readBackMismatches = VerifyLoanHistory.mismatches(
        withinBatch(after),
        incoming
      )

      require(readBackMismatches == 0)

      require(
        afterRows == beforeRows + appended
      )

      require(
        ReconcileCdcFixture.duplicateGroups(
          after, "commit_lsn", "position"
        ) == 0
      )

      require(beforeSnapshots.subsetOf(afterSnapshots))

      require(
        (afterSnapshots -- beforeSnapshots).size ==
          (if (appended > 0) 1 else 0)
      )

      val committed = spark.table(s"$table.snapshots")
        .filter(
          col("summary").getItem("lab.batch-id") === id
        )

      require(committed.count() == 1)

      require(
        committed.filter(
          col("summary").getItem("lab.source-sha256") === sourceHash
        ).count() == 1
      )

      require(
        committed.filter(
          col("summary").getItem("lab.decoded-sha256") === decodedHash
        ).count() == 1
      )

      committed.select(
        "snapshot_id", "parent_id", "operation"
      ).show(false)

      println(s"Rows appended: $appended")
      println(s"Rows after: $afterRows")
      println(s"Snapshots after: ${afterSnapshots.size}")
      println(s"Read-back mismatches: $readBackMismatches")
      println("BATCH VERIFIED")

    } finally {
      spark.stop()
    }
  }
}
