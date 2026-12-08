import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

import scala.collection.JavaConverters._

object ReconcileCdcFixture {

  case class Effect(
    source_xid: Long,
    position: Long,
    size: Long,
    table_name: String,
    op: String,
    business_key: String,
    before_image: String,
    after_image: String,
    commit_lsn: Long,
    tx_order: Long
  )

  val keys = Map(
    "merchants" -> Seq("merchant_id", "snapshot_at"),
    "merchant_transactions" -> Seq("transaction_id"),
    "loan_applications" -> Seq("application_id"),
    "loan_repayments" -> Seq("repayment_id"),
    "risk_events" -> Seq("alert_id")
  )

  def mapper(): ObjectMapper =
    new ObjectMapper()
      .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)

  def field(node: JsonNode, name: String): JsonNode = {
    val value = node.get(name)
    require(value != null, s"Missing field: $name")
    value
  }

  def number(node: JsonNode, name: String): Long = {
    val value = field(node, name)

    require(
      value.isIntegralNumber && value.canConvertToLong,
      s"Expected integer: $name"
    )

    val result = value.longValue()
    require(result >= 0, s"Negative value: $name")
    result
  }

  def string(node: JsonNode, name: String): String = {
    val value = field(node, name)
    require(value.isTextual, s"Expected string: $name")
    value.textValue()
  }

  def sortedJson(m: ObjectMapper, node: JsonNode): JsonNode = {
    if (node.isObject) {
      val result = m.createObjectNode()

      node.fieldNames().asScala.toSeq.sorted.foreach { name =>
        result.set[JsonNode](
          name,
          sortedJson(m, field(node, name))
        )
      }

      result
    } else if (node.isArray) {
      val result = m.createArrayNode()

      node.elements().asScala.foreach { element =>
        result.add(sortedJson(m, element))
      }

      result
    } else {
      node
    }
  }

  def canonical(m: ObjectMapper, node: JsonNode): String =
    m.writeValueAsString(sortedJson(m, node))

  def businessKey(
    m: ObjectMapper,
    table: String,
    row: JsonNode
  ): String = {

    val result = m.createObjectNode()

    keys(table).foreach { name =>
      val value = field(row, name)
      require(!value.isNull, s"Null business key: $name")
      result.set[JsonNode](name, value)
    }

    canonical(m, result)
  }

  def parseSource(m: ObjectMapper, line: String): Effect = {
    val node = m.readTree(line)
    val table = string(node, "table_name")
    val after = field(node, "after_image")
    val key = canonical(m, field(node, "business_key"))

    require(key == businessKey(m, table, after))

    Effect(
      number(node, "source_xid"),
      number(node, "position"),
      number(node, "size"),
      table,
      string(node, "op"),
      key,
      canonical(m, field(node, "before_image")),
      canonical(m, after),
      -1L,
      number(node, "tx_order")
    )
  }

  def parseDecoded(m: ObjectMapper, line: String): Effect = {
    val node = m.readTree(line)
    val source = field(node, "source")
    val tx = field(node, "transaction")

    require(number(node, "envelope_version") == 1)
    require(string(source, "db") == "spark_phase07")
    require(string(source, "schema") == "public")

    val table = string(source, "table")
    val op = string(node, "op")
    val before = field(node, "before")
    val after = field(node, "after")

    require(keys.contains(table))
    require(after.isObject)

    require(
      (op == "c" && before.isNull) ||
      (op == "u" &&
        table == "loan_applications" &&
        before.isObject),
      s"Invalid operation or before image: $op $table"
    )

    val key = businessKey(m, table, after)

    if (op == "u") {
      require(businessKey(m, table, before) == key)
    }

    Effect(
      number(tx, "id"),
      number(tx, "position"),
      number(tx, "size"),
      table,
      op,
      key,
      canonical(m, before),
      canonical(m, after),
      number(source, "commit_lsn"),
      -1L
    )
  }

  def duplicateGroups(
    df: DataFrame,
    columns: String*
  ): Long = {
    df.groupBy(columns.map(col): _*)
      .count()
      .filter(col("count") > 1)
      .count()
  }

  def incompleteTransactions(df: DataFrame): Long = {
    df.groupBy("source_xid")
      .agg(
        count(lit(1)).as("rows"),
        countDistinct("position").as("positions"),
        countDistinct("size").as("size_versions"),
        min("size").as("expected"),
        min("position").as("first_position"),
        max("position").as("last_position")
      )
      .filter(
        (col("size_versions") =!= 1) ||
        (col("expected") < 1) ||
        (col("rows") =!= col("expected")) ||
        (col("positions") =!= col("expected")) ||
        (col("first_position") =!= 0) ||
        (col("last_position") =!=
          (col("expected") - 1))
      )
      .count()
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ReconcileCdcFixture")
      .getOrCreate()

    import spark.implicits._

    try {
      val landing = args.headOption.getOrElse(
        "data/cdc/phase07/landing"
      )

      val source = spark.read
        .textFile("data/cdc/phase07/source-effects.ndjson")
        .mapPartitions { lines =>
          val m = mapper()
          lines.map(line => parseSource(m, line))
        }
        .toDF()
        .cache()

      val decoded = spark.read
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.ndjson.gz")
        .textFile(landing)
        .mapPartitions { lines =>
          val m = mapper()
          lines.map(line => parseDecoded(m, line))
        }
        .toDF()
        .cache()

      val sourceCount = source.count()
      val decodedCount = decoded.count()

      val columns = Seq(
        "source_xid",
        "position",
        "size",
        "table_name",
        "op",
        "business_key",
        "before_image",
        "after_image"
      )

      val expected = source.select(columns.map(col): _*)
      val actual = decoded.select(columns.map(col): _*)

      val sourceOnly = expected.exceptAll(actual).count()
      val decodedOnly = actual.exceptAll(expected).count()

      val sourceDuplicates =
        duplicateGroups(source, "source_xid", "position")

      val decodedDuplicates =
        duplicateGroups(decoded, "source_xid", "position")

      val cdcDuplicates =
        duplicateGroups(decoded, "commit_lsn", "position")

      val sourceIncomplete =
        incompleteTransactions(source)

      val decodedIncomplete =
        incompleteTransactions(decoded)

      val xidConflicts = decoded
        .groupBy("source_xid")
        .agg(countDistinct("commit_lsn").as("lsns"))
        .filter(col("lsns") =!= 1)
        .count()

      val lsnConflicts = decoded
        .groupBy("commit_lsn")
        .agg(countDistinct("source_xid").as("xids"))
        .filter(col("xids") =!= 1)
        .count()

      val orderViolations = source
        .select("tx_order", "source_xid")
        .distinct()
        .join(
          decoded.select("source_xid", "commit_lsn").distinct(),
          Seq("source_xid")
        )
        .withColumn(
          "previous_lsn",
          lag("commit_lsn", 1).over(
            Window.orderBy("tx_order")
          )
        )
        .filter(col("commit_lsn") <= col("previous_lsn"))
        .count()

      decoded
        .select(
          "commit_lsn",
          "source_xid",
          "position",
          "size",
          "table_name",
          "op"
        )
        .orderBy("commit_lsn", "position")
        .show(false)

      println(s"Source effects: $sourceCount")
      println(s"Decoded effects: $decodedCount")
      println(s"Unmatched source effects: $sourceOnly")
      println(s"Unmatched decoded effects: $decodedOnly")
      println(s"Source duplicate groups: $sourceDuplicates")
      println(s"Decoded duplicate groups: $decodedDuplicates")
      println(s"CDC identity duplicate groups: $cdcDuplicates")
      println(s"Incomplete source transactions: $sourceIncomplete")
      println(s"Incomplete decoded transactions: $decodedIncomplete")
      println(s"XID conflicts: $xidConflicts")
      println(s"LSN conflicts: $lsnConflicts")
      println(s"Transaction order violations: $orderViolations")

      require(
        sourceCount == 7 &&
        decodedCount == sourceCount &&
        sourceOnly == 0 &&
        decodedOnly == 0 &&
        sourceDuplicates == 0 &&
        decodedDuplicates == 0 &&
        cdcDuplicates == 0 &&
        sourceIncomplete == 0 &&
        decodedIncomplete == 0 &&
        xidConflicts == 0 &&
        lsnConflicts == 0 &&
        orderViolations == 0,
        "CDC RECONCILIATION FAILED"
      )

      println("CDC RECONCILIATION PASSED")

    } finally {
      spark.stop()
    }
  }
}
