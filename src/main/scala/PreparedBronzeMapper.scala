import com.fasterxml.jackson.databind.JsonNode
import org.apache.spark.sql.Row

import java.sql.{Date, Timestamp}
import java.time.ZoneOffset

final class PreparedBronzeMapper(
    contract: Map[String, Vector[BuildBronzeContractPilot.Field]],
    sourceDb: String
) {

  import BuildBronzeContractPilot._

  private case class Plan(
      fields: Vector[Field],
      businessKeys: Set[String],
      indexes: Map[String, Int],
      loan: Boolean
  )

  private val plans = contract.map { case (table, fields) =>

    val loan = table == "loan_applications"

    val businessKeys = fields.filterNot { field =>
      envelopePaths.contains(field.name) ||
        (loan && field.name.startsWith("before_"))
    }.map(_.name).toSet

    val indexes = fields.zipWithIndex.map {
      case (field, index) => field.name -> index
    }.toMap

    table -> Plan(fields, businessKeys, indexes, loan)
  }

  private val eventKeys = Set(
    "envelope_version", "op", "source", "transaction",
    "event_ts", "event_date", "ts_ms", "ingested_at",
    "flags", "before", "after"
  )

  private val sourceKeys = Set(
    "db", "schema", "table", "commit_lsn",
    "change_lsn", "commit_ts"
  )

  private val transactionKeys = Set(
    "id", "position", "size"
  )

  private val nonNegativeFields = Vector(
    "commit_lsn", "change_lsn", "transaction_xid", "ts_ms"
  )

  private def checkObjectKeys(
      node: JsonNode,
      expected: Set[String],
      label: String
  ): Unit = {

    require(
      node != null && node.isObject,
      s"$label is not an object"
    )

    require(
      node.size() == expected.size &&
        expected.forall(key => node.has(key)),
      s"$label fields differ from contract"
    )
  }

  def mapEvent(event: JsonNode): (String, Row) = {

    checkObjectKeys(event, eventKeys, "event")

    val source = event.get("source")
    val transaction = event.get("transaction")

    checkObjectKeys(source, sourceKeys, "source")
    checkObjectKeys(transaction, transactionKeys, "transaction")

    require(text(source.get("db")) == sourceDb)
    require(text(source.get("schema")) == "public")

    val table = text(source.get("table"))
    require(plans.contains(table))

    val plan = plans(table)
    val op = text(event.get("op"))

    require(op == "c" || (plan.loan && op == "u"))

    val after = event.get("after")
    val before = event.get("before")

    checkObjectKeys(after, plan.businessKeys, "after")

    if (op == "u") {
      checkObjectKeys(before, plan.businessKeys, "before")
    } else {
      require(before.isNull)
    }

    val values = plan.fields.map { field =>

      envelopePaths.get(field.name) match {

        case Some(path) =>
          val node = path.foldLeft(event) {
            (current, key) => current.get(key)
          }

          convert(node, field)

        case None if plan.loan &&
            field.name.startsWith("before_") =>

          if (before.isNull) null
          else convert(
            before.get(field.name.stripPrefix("before_")),
            field
          )

        case None =>
          convert(after.get(field.name), field)
      }
    }

    def value(name: String): Any =
      values(plan.indexes(name))

    require(value("envelope_version") == 1)

    nonNegativeFields.foreach { name =>
      require(value(name).asInstanceOf[Long] >= 0)
    }

    val position =
      value("transaction_position").asInstanceOf[Int]

    val size =
      value("transaction_size").asInstanceOf[Int]

    require(size >= 1 && position >= 0 && position < size)

    val eventDate = value("event_date").asInstanceOf[Date]
    val eventTs = value("event_ts").asInstanceOf[Timestamp]

    val sastDate = eventTs.toInstant
      .atOffset(ZoneOffset.ofHours(2))
      .toLocalDate

    require(eventDate.toLocalDate == sastDate)

    (table, Row.fromSeq(values))
  }
}
