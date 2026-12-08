import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets
import java.sql.{Date, Timestamp}
import java.time.{LocalDate, LocalDateTime, ZoneOffset}
import java.time.format.{DateTimeFormatter, ResolverStyle}

import scala.collection.JavaConverters._

object BuildBronzeContractPilot {

  case class Field(name: String, kind: String, required: Boolean)

  val envelopePaths = Map(
    "op" -> Seq("op"),
    "event_date" -> Seq("event_date"),
    "event_ts" -> Seq("event_ts"),
    "commit_lsn" -> Seq("source", "commit_lsn"),
    "change_lsn" -> Seq("source", "change_lsn"),
    "commit_ts" -> Seq("source", "commit_ts"),
    "transaction_position" -> Seq("transaction", "position"),
    "transaction_size" -> Seq("transaction", "size"),
    "transaction_xid" -> Seq("transaction", "id"),
    "ts_ms" -> Seq("ts_ms"),
    "ingested_at" -> Seq("ingested_at"),
    "flags" -> Seq("flags"),
    "envelope_version" -> Seq("envelope_version")
  )

  val timestampFormat = DateTimeFormatter
    .ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
    .withResolverStyle(ResolverStyle.STRICT)

  def checkKeys(
      node: JsonNode,
      expected: Set[String],
      label: String
  ): Unit = {
    require(node != null && node.isObject, s"$label is not an object")
    require(
      node.fieldNames().asScala.toSet == expected,
      s"$label fields differ from contract"
    )
  }

  def text(node: JsonNode): String = {
    require(node != null && node.isTextual, s"Expected text: $node")
    val value = node.textValue()
    require(StandardCharsets.UTF_8.newEncoder().canEncode(value))
    value
  }

  def schemaFor(fields: Vector[Field]): StructType = {
    StructType(fields.map { field =>
      val dataType = field.kind match {
        case "string" => StringType
        case "int" => IntegerType
        case "long" => LongType
        case "boolean" => BooleanType
        case "date" => DateType
        case "timestamptz" => TimestampType
        case k if k.startsWith("list<") && k.contains("string") =>
          ArrayType(StringType, containsNull = field.name != "flags")
        case other =>
          throw new IllegalArgumentException(s"Unknown type: $other")
      }

      StructField(field.name, dataType, nullable = !field.required)
    })
  }

  def convert(node: JsonNode, field: Field): Any = {
    require(node != null, s"Missing field: ${field.name}")

    if (node.isNull) {
      require(!field.required, s"Null required field: ${field.name}")
      return null
    }

    field.kind match {
      case "string" =>
        val value = text(node)

        if (field.name.stripPrefix("before_") == "total_cost_percent") {
          require(value.matches("-?[0-9]+(\\.[0-9]+)?"))
        }

        value

      case "int" =>
        require(node.isIntegralNumber && node.canConvertToInt)
        node.intValue()

      case "long" =>
        require(node.isIntegralNumber && node.canConvertToLong)
        node.longValue()

      case "boolean" =>
        require(node.isBoolean)
        node.booleanValue()

      case "date" =>
        val value = text(node)
        require(value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}"))
        val date = LocalDate.parse(value)
        require(date.getYear >= 1)
        Date.valueOf(date)

      case "timestamptz" =>
        val dateTime = LocalDateTime.parse(
          text(node),
          timestampFormat
        )

        require(dateTime.getYear >= 1 && dateTime.getYear <= 9999)
        Timestamp.from(dateTime.toInstant(ZoneOffset.UTC))

      case k if k.startsWith("list<") && k.contains("string") =>
        require(node.isArray)

        node.elements().asScala.map { item =>
          if (field.name == "flags") {
            val flag = text(item)
            require(Set("noop_update", "event_time_fallback").contains(flag))
            flag
          } else {
            if (item.isNull) null else text(item)
          }
        }.toVector

      case other =>
        throw new IllegalArgumentException(s"Unknown type: $other")
    }
  }

  def mapEvent(
      event: JsonNode,
      contract: Map[String, Vector[Field]],
      sourceDb: String
  ): (String, Row) = {

    checkKeys(
      event,
      Set(
        "envelope_version", "op", "source", "transaction",
        "event_ts", "event_date", "ts_ms", "ingested_at",
        "flags", "before", "after"
      ),
      "event"
    )

    val source = event.get("source")
    val transaction = event.get("transaction")

    checkKeys(
      source,
      Set("db", "schema", "table", "commit_lsn",
          "change_lsn", "commit_ts"),
      "source"
    )

    checkKeys(
      transaction,
      Set("id", "position", "size"),
      "transaction"
    )

    require(text(source.get("db")) == sourceDb)
    require(text(source.get("schema")) == "public")

    val table = text(source.get("table"))
    require(contract.contains(table))

    val fields = contract(table)
    val op = text(event.get("op"))
    val loan = table == "loan_applications"

    require(op == "c" || (loan && op == "u"))

    val businessFields = fields.filterNot { field =>
      envelopePaths.contains(field.name) ||
        (loan && field.name.startsWith("before_"))
    }

    val after = event.get("after")
    val before = event.get("before")

    checkKeys(after, businessFields.map(_.name).toSet, "after")

    if (op == "u") {
      checkKeys(before, businessFields.map(_.name).toSet, "before")
    } else {
      require(before.isNull)
    }

    val values = fields.map { field =>
      val value =
        if (envelopePaths.contains(field.name)) {
          val node = envelopePaths(field.name)
            .foldLeft(event)((current, key) => current.get(key))

          convert(node, field)

        } else if (loan && field.name.startsWith("before_")) {
          if (before.isNull) null
          else convert(before.get(field.name.stripPrefix("before_")), field)

        } else {
          convert(after.get(field.name), field)
        }

      field.name -> value
    }.toMap

    require(values("envelope_version") == 1)

    Seq("commit_lsn", "change_lsn", "transaction_xid", "ts_ms")
      .foreach(name => require(values(name).asInstanceOf[Long] >= 0))

    val position = values("transaction_position").asInstanceOf[Int]
    val size = values("transaction_size").asInstanceOf[Int]

    require(size >= 1 && position >= 0 && position < size)

    val eventDate = values("event_date").asInstanceOf[Date]
    val eventTs = values("event_ts").asInstanceOf[Timestamp]

    val sastDate = eventTs.toInstant
      .atOffset(ZoneOffset.ofHours(2))
      .toLocalDate

    require(eventDate.toLocalDate == sastDate)

    (table, Row.fromSeq(fields.map(f => values(f.name))))
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("BronzeContractPilot")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val reference = "runs/bronze-contract-pilot/python"
    val output = "runs/bronze-contract-pilot/scala"

    require(!Files.exists(Paths.get(output)), "Output already exists")

    val mapper = new ObjectMapper()

    val contractJson = mapper.readTree(
      Files.readAllBytes(
        Paths.get(reference, "schema-contract.json")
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

    val mapped = spark.read
      .option("recursiveFileLookup", "true")
      .option("pathGlobFilter", "*.ndjson.gz")
      .text("data/cdc/phase07/landing")
      .rdd
      .mapPartitions { rows =>
        val parser = new ObjectMapper()

        rows.map { row =>
          mapEvent(
            parser.readTree(row.getString(0)),
            contract,
            "spark_phase07"
          )
        }
      }
      .persist(StorageLevel.MEMORY_AND_DISK)

    try {
      require(mapped.count() == 7)

      Files.createDirectory(Paths.get(output))

      contract.toSeq.sortBy(_._1).foreach { case (table, fields) =>
        val rows = mapped
          .filter(_._1 == table)
          .map(_._2)

        val df = spark.createDataFrame(rows, schemaFor(fields))

        val path = s"$output/$table"

        df.orderBy("commit_lsn", "transaction_position")
          .write
          .mode("errorifexists")
          .option("compression", "snappy")
          .parquet(path)

        val actual = spark.read.parquet(path)
        val expected = spark.read.parquet(s"$reference/$table.parquet")

        val actualTypes = actual.schema.fields.toVector
          .map(f => (f.name, f.dataType.simpleString))

        val expectedTypes = expected.schema.fields.toVector
          .map(f => (f.name, f.dataType.simpleString))

        require(actualTypes == expectedTypes, s"Schema mismatch: $table")

        val missing = expected.exceptAll(actual).count()
        val extra = actual.exceptAll(expected).count()

        require(missing == 0 && extra == 0)

        println(
          s"VERIFIED $table: ${actual.count()} rows, " +
          s"$missing missing, $extra extra"
        )
      }

      println("SCALA BRONZE PILOT VERIFIED")

    } finally {
      mapped.unpersist()
      spark.stop()
    }
  }
}
