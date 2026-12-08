import com.fasterxml.jackson.databind.{
  DeserializationFeature, JsonNode, ObjectMapper
}
import org.apache.commons.compress.compressors.gzip.GzipCompressorInputStream
import org.apache.spark.sql.SparkSession

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.net.URI
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.LocalDate

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

object BenchmarkValidationScala {

  import BuildBronzeContractPilot._
  import CdcValidationIndex._

  case class Input(path: String, rows: Long, bytes: Long)

  private val objectName =
    """cdc/cdc_r01/([a-z_]+)/event_date=([0-9]{4}-[0-9]{2}-[0-9]{2})/lsn_([0-9a-f]{16})_([0-9a-f]{16})\.ndjson\.gz""".r

  def parseObject(
      number: Int,
      key: String,
      path: String
  ): LandedObject = {

    key match {
      case objectName(table, date, first, last) =>

        require(LocalDate.parse(date).getYear >= 1)

        val firstLsn = java.lang.Long.parseUnsignedLong(first, 16)
        val lastLsn = java.lang.Long.parseUnsignedLong(last, 16)

        require(
          java.lang.Long.compareUnsigned(firstLsn, lastLsn) <= 0,
          s"INVALID_LSN_RANGE: $key"
        )

        LandedObject(
          number, key, path, table, date, firstLsn, lastLsn
        )

      case _ =>
        throw new IllegalArgumentException(
          s"INVALID_OBJECT_NAME: $key"
        )
    }
  }

  def decompress(payload: Array[Byte]): Iterator[String] = {

    val input = new ByteArrayInputStream(payload)
    val output = new ByteArrayOutputStream()

    while (input.available() > 0) {

      val remaining = input.available()

      val gzip = new GzipCompressorInputStream(input, false)

      try {
        gzip.transferTo(output)
      } finally {
        gzip.close()
      }

      require(input.available() < remaining)

      // Python gzip accepts zero padding after a member.
      var scanning = true

      while (scanning && input.available() > 0) {
        input.mark(1)

        if (input.read() != 0) {
          input.reset()
          scanning = false
        }
      }
    }

    val raw = output.toByteArray

    require(
      raw.nonEmpty && raw.last == 10.toByte,
      "NDJSON must end with a line feed"
    )

    val text = StandardCharsets.UTF_8
      .newDecoder()
      .decode(ByteBuffer.wrap(raw))
      .toString

    val lines = text.split("\n", -1)

    lines.iterator.take(lines.length - 1)
  }

  def orderedColumns(
      node: JsonNode,
      expected: Vector[String]
  ): Boolean = {

    node != null &&
      node.isObject &&
      node.fieldNames().asScala.sameElements(expected.iterator)
  }

  def summarise(
      obj: LandedObject,
      payload: Array[Byte],
      parser: ObjectMapper,
      prepared: PreparedBronzeMapper,
      hasher: CdcContentHasher,
      columnOrder: Map[String, Vector[String]]
  ): ObjectSummary = {

    val lsns = Array.newBuilder[Long]
    val positions = Array.newBuilder[Int]
    val sizes = Array.newBuilder[Int]
    val ops = Array.newBuilder[Byte]
    val hashes = Array.newBuilder[Long]

    val lines = try {
      decompress(payload)
    } catch {
      case NonFatal(error) =>
        throw new IllegalArgumentException(
          s"INVALID_OBJECT_FRAME: ${obj.key}",
          error
        )
    }

    lines.zipWithIndex.foreach { case (line, i) =>

      try {

        val event = parser.readTree(line)

        require(event != null && event.isObject)

        // Perform the full typed mapping, then discard the row.
        val (table, _) = prepared.mapEvent(event)

        require(table == obj.table, "OBJECT_TABLE_MISMATCH")

        require(
          event.get("event_date").textValue() == obj.eventDate,
          "OBJECT_DATE_MISMATCH"
        )

        val expectedColumns = columnOrder(table)

        require(
          orderedColumns(event.get("after"), expectedColumns),
          "INVALID_AFTER_COLUMN_ORDER"
        )

        val op = event.get("op").textValue()

        if (op == "u") {
          require(
            orderedColumns(event.get("before"), expectedColumns),
            "INVALID_BEFORE_COLUMN_ORDER"
          )
        }

        val source = event.get("source")
        val transaction = event.get("transaction")

        val lsn = source.get("commit_lsn").longValue()
        val position = transaction.get("position").intValue()
        val size = transaction.get("size").intValue()

        require(size <= 10000000, "TRANSACTION_TOO_LARGE")

        require(
          java.lang.Long.compareUnsigned(lsn, obj.firstLsn) >= 0 &&
          java.lang.Long.compareUnsigned(lsn, obj.lastLsn) <= 0,
          "EVENT_OUTSIDE_OBJECT_LSN_RANGE"
        )

        lsns += lsn
        positions += position
        sizes += size
        ops += (if (op == "c") 0.toByte else 1.toByte)
        hashes += hasher.hash(event)

      } catch {
        case NonFatal(error) =>
          throw new IllegalArgumentException(
            s"INVALID_EVENT: ${obj.key}, line ${i + 1}: " +
              error.getMessage,
            error
          )
      }
    }

    ObjectSummary(
      obj.number,
      lsns.result(),
      positions.result(),
      sizes.result(),
      ops.result(),
      hashes.result()
    )
  }

  def main(args: Array[String]): Unit = {

    require(args.length == 2)

    val scope = args(0)
    val mode = args(1)

    require(Set("full", "base", "increment").contains(scope))
    require(Set("clean", "general").contains(mode))

    val root = sys.env.getOrElse(
      "BRONZE_BENCH_ROOT",
      "data/cdc/phase07/bench-100k"
    )

    val parser = new ObjectMapper()

    val manifest = parser.readTree(
      Files.readAllBytes(Paths.get(root, "manifest.json"))
    )

    val sourceDb = manifest.get("source_db").textValue()

    val selected = manifest.get("files").elements().asScala
      .map { item =>
        Input(
          item.get("path").textValue(),
          item.get("rows").longValue(),
          item.get("bytes").longValue()
        )
      }
      .filter(item =>
        scope == "full" || item.path.startsWith(s"$scope/")
      )
      .toVector

    val entries = selected.map { item =>

      val parts = item.path.split("/", 2)

      require(parts.length == 2)

      val absolute = Paths.get(root, item.path)
        .toAbsolutePath
        .normalize()
        .toString

      parts(1) -> absolute
    }.sortBy(_._1)

    require(entries.map(_._1).distinct.size == entries.size)

    val expectedRows = selected.map(_.rows).sum

    val contractJson = parser.readTree(
      Files.readAllBytes(Paths.get(
        "runs/bronze-contract-pilot/python/schema-contract.json"
      ))
    )

    val contract = contractJson.fields().asScala.map { entry =>

      val fields = entry.getValue.elements().asScala.map { field =>
        Field(
          field.get("name").asText(),
          field.get("type").asText().replace(" ", ""),
          field.get("required").asBoolean()
        )
      }.toVector

      entry.getKey -> fields
    }.toMap

    val columnOrder = contract.map { case (table, fields) =>

      val business = fields.filterNot { field =>
        envelopePaths.contains(field.name) ||
          (table == "loan_applications" &&
            field.name.startsWith("before_"))
      }.map(_.name)

      table -> business
    }

    val spark = SparkSession.builder()
      .appName(s"BronzeValidation-$scope-$mode")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val start = System.nanoTime()
      val cpuStart = BenchmarkBronzeScala.cpuTime()

      val objects = entries.zipWithIndex.map {
        case ((key, path), number) =>
          parseObject(number, key, path)
      }

      val byPath = objects.map(obj => obj.path -> obj).toMap

      val summaries =
        if (objects.isEmpty) {

          Array.empty[ObjectSummary]

        } else {

          spark.read
            .format("binaryFile")
            .load(objects.map(_.path): _*)
            .select("path", "content")
            .rdd
            .mapPartitions { rows =>

              val partitionParser = new ObjectMapper()
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)

              val prepared = new PreparedBronzeMapper(
                contract,
                sourceDb
              )

              val hasher = new CdcContentHasher()

              rows.map { row =>

                val path = Paths.get(new URI(row.getString(0)))
                  .toAbsolutePath
                  .normalize()
                  .toString

                val obj = byPath(path)

                summarise(
                  obj,
                  row.getAs[Array[Byte]](1),
                  partitionParser,
                  prepared,
                  hasher,
                  columnOrder
                )
              }
            }
            .collect()
            .sortBy(_.number)
        }

      require(summaries.length == objects.length)

      val index = new Index(
        objects,
        contract.keys.toVector.sorted
      )

      summaries.foreach(index.add)

      index.requireComplete()

      val summary = index.summary()

      val cpuEnd = BenchmarkBronzeScala.cpuTime()
      val elapsed = (System.nanoTime() - start) / 1e9

      require(summary.eventsRead == expectedRows)

      if (mode == "clean") {
        require(summary.uniqueEvents == expectedRows)
        require(summary.duplicates == 0)
      }

      val report = parser.createObjectNode()

      report.put("objects", summary.objects)
      report.put("events_read", summary.eventsRead)
      report.put("unique_events", summary.uniqueEvents)
      report.put("duplicates", summary.duplicates)
      report.put("transactions", summary.transactions)
      report.put("incomplete", summary.incomplete)

      val tables = report.putObject("by_table")

      summary.byTable.toSeq.sortBy(_._1).foreach {
        case (table, (creates, updates)) =>

          val counts = tables.putObject(table)

          counts.put("c", creates)
          counts.put("u", updates)
      }

      val (identity, content) = index.digests()

      println(
        parser.writerWithDefaultPrettyPrinter()
          .writeValueAsString(report)
      )

      println(s"Scope: $scope")
      println(f"Elapsed seconds: $elapsed%.3f")
      println(f"CPU seconds: ${(cpuEnd - cpuStart) / 1e9}%.3f")
      println(f"Rows/sec: ${expectedRows / elapsed}%.2f")
      println(s"Input bytes: ${selected.map(_.bytes).sum}")
      println(s"Identity digest: $identity")
      println(s"Content digest: $content")

      println("SCALA VALIDATION VERIFIED")

    } catch {
      case NonFatal(error) =>
        System.err.println(
          s"SCALA VALIDATION FAILED: ${error.getMessage}"
        )
        throw error
    } finally {
      spark.stop()
    }
  }
}
