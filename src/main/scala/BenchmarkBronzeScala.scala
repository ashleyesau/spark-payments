import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession

import java.io.ByteArrayInputStream
import java.lang.management.ManagementFactory
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.zip.GZIPInputStream

import scala.collection.JavaConverters._

object BenchmarkBronzeScala {

  import BuildBronzeContractPilot._

  case class Input(path: String, rows: Long, bytes: Long)

  def cpuTime(): Long = {
    ManagementFactory.getOperatingSystemMXBean match {
      case bean: com.sun.management.OperatingSystemMXBean =>
        bean.getProcessCpuTime
      case _ => -1L
    }
  }

  def decompress(payload: Array[Byte]): Iterator[String] = {
    val gzip = new GZIPInputStream(
      new ByteArrayInputStream(payload)
    )

    val raw = try gzip.readAllBytes()
    finally gzip.close()

    require(raw.nonEmpty && raw.last == 10.toByte)

    val content = StandardCharsets.UTF_8
      .newDecoder()
      .decode(ByteBuffer.wrap(raw))
      .toString

    val lines = content.split("\n", -1)

    lines.iterator.take(lines.length - 1)
  }

  def main(args: Array[String]): Unit = {

    val action = args(0)
    val scope = args(1)
    val output = args(2)

    require(
      Set("transform", "verify", "verify-sorted").contains(action)
    )
    require(Set("full", "base", "increment").contains(scope))

    val root = sys.env.getOrElse(
      "BRONZE_BENCH_ROOT",
      "data/cdc/phase07/bench-100k"
    )
    val usePrepared =
      sys.env.get("BRONZE_PREPARED_MAPPER").contains("1")
    val parser = new ObjectMapper()

    val manifest = parser.readTree(
      Files.readAllBytes(Paths.get(root, "manifest.json"))
    )

    val sourceDb = manifest.get("source_db").asText()

    val selected = manifest.get("files").elements().asScala
      .map { item =>
        Input(
          item.get("path").asText(),
          item.get("rows").asLong(),
          item.get("bytes").asLong()
        )
      }
      .filter(item =>
        scope == "full" || item.path.startsWith(s"$scope/")
      )
      .toVector

    val groups = selected
      .groupBy(_.path.split("/")(3))
      .toSeq
      .sortBy(_._1)

    val expectedRows = selected.map(_.rows).sum

    val contractJson = parser.readTree(
      Files.readAllBytes(
        Paths.get(
          "runs/bronze-contract-pilot/python/schema-contract.json"
        )
      )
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

    val schemas = groups.map { case (table, _) =>
      table -> schemaFor(contract(table))
    }.toMap

    val spark = SparkSession.builder()
      .appName(s"BronzeBenchmark-$action-$scope")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      if (action == "transform") {

        require(!Files.exists(Paths.get(output)))
        Files.createDirectories(Paths.get(output))

        val start = System.nanoTime()
        val cpuStart = cpuTime()

        groups.foreach { case (table, inputs) =>

          val paths = inputs.map(item => s"$root/${item.path}")

          val rows = spark.read
            .format("binaryFile")
            .load(paths: _*)
            .select("content")
            .rdd
            .mapPartitions { objects =>
              val mapper = new ObjectMapper()

              val prepared =
                if (usePrepared)
                  Some(new PreparedBronzeMapper(contract, sourceDb))
                else None

                objects.flatMap { obj =>
                  val payload = obj.getAs[Array[Byte]](0)

                  decompress(payload).map { line =>

                    val event = mapper.readTree(line)

                    val (eventTable, row) = prepared match {
                      case Some(p) => p.mapEvent(event)
                      case None => mapEvent(event, contract, sourceDb)
                    }

                    require(eventTable == table)
                    row
                  }
                }
            }

          val df = spark.createDataFrame(
            rows,
            schemas(table)
          )

          df.repartition(1)
            .sortWithinPartitions(
              "commit_lsn",
              "transaction_position"
            )
            .write
            .mode("errorifexists")
            .option("compression", "snappy")
            .parquet(s"$output/$table")
        }

        val cpuEnd = cpuTime()
        val elapsed = (System.nanoTime() - start) / 1e9

        val stream = Files.walk(Paths.get(output))

        val dataFiles = try {
          stream.iterator().asScala.filter { path =>
            Files.isRegularFile(path) &&
              path.toString.endsWith(".parquet")
          }.toVector
        } finally {
          stream.close()
        }

        println(s"Scope: $scope")
        println(s"Expected rows: $expectedRows")
        println(f"Elapsed seconds: $elapsed%.3f")

        if (cpuStart >= 0 && cpuEnd >= cpuStart) {
          val cpu = (cpuEnd - cpuStart) / 1e9
          println(f"CPU seconds: $cpu%.3f")
        }

        println(f"Rows/sec: ${expectedRows / elapsed}%.2f")
        println(s"Input bytes: ${selected.map(_.bytes).sum}")
        println(s"Output bytes: ${dataFiles.map(p => Files.size(p)).sum}")
        println(s"Output files: ${dataFiles.size}")

      } else {

        val pythonReference = args(3)

        groups.foreach { case (table, inputs) =>

          val actual = spark.read.parquet(s"$output/$table")

          val expected = spark.read.parquet(
            s"$pythonReference/$table.parquet"
          )

          val actualTypes = actual.schema.fields.toVector
            .map(f => (f.name, f.dataType.simpleString))

          val expectedTypes = expected.schema.fields.toVector
            .map(f => (f.name, f.dataType.simpleString))

          require(actualTypes == expectedTypes)

          val wanted = inputs.map(_.rows).sum

          val (count, missing, extra) =
            if (action == "verify-sorted") {

              require(actual.inputFiles.length == 1)
              require(expected.inputFiles.length == 1)

              val left = actual.rdd
              val right = expected.rdd

              require(left.getNumPartitions == 1)
              require(right.getNumPartitions == 1)

              val lsnIndex = actual.schema.fieldIndex("commit_lsn")
              val positionIndex =
                actual.schema.fieldIndex("transaction_position")

              val result = left.zipPartitions(right) {
                (actualRows, expectedRows) =>

                  val ordering = implicitly[Ordering[(Long, Int)]]

                  var previous: Option[(Long, Int)] = None
                  var checked = 0L

                  while (actualRows.hasNext && expectedRows.hasNext) {

                    val a = actualRows.next()
                    val e = expectedRows.next()

                    require(!e.isNullAt(lsnIndex))
                    require(!e.isNullAt(positionIndex))

                    val key = (
                      e.getLong(lsnIndex),
                      e.getInt(positionIndex)
                    )

                    require(
                      previous.forall(p => ordering.lt(p, key)),
                      s"Invalid order or duplicate identity: $key"
                    )

                    require(a == e, s"Row mismatch at $key")

                    previous = Some(key)
                    checked += 1L
                  }

                  require(
          !actualRows.hasNext && !expectedRows.hasNext,
          "Unequal input lengths"
        )

        Iterator.single(checked)
    }.collect()

    require(result.length == 1)
    require(result.head == wanted)

    (result.head, 0L, 0L)

  } else {

    val actualCount = actual.count()
    val referenceCount = expected.count()

    require(actualCount == wanted)
    require(referenceCount == wanted)

    val missingCount = expected.exceptAll(actual).count()
    val extraCount =
      actualCount - referenceCount + missingCount

    require(missingCount == 0 && extraCount == 0)

    (actualCount, missingCount, extraCount)
  }

          println(
            s"VERIFIED $table: $count rows, " +
            s"$missing missing, $extra extra"
          )
        }

        println("SCALA BENCHMARK OUTPUT VERIFIED")
      }

    } finally {
      spark.stop()
    }
  }
}
