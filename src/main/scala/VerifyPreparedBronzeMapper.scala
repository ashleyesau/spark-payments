import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.Row

import java.nio.file.{Files, Paths}

import scala.collection.JavaConverters._

object VerifyPreparedBronzeMapper {

  import BuildBronzeContractPilot._

  def main(args: Array[String]): Unit = {

    val parser = new ObjectMapper()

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

    val sourceDb = "spark_phase07"
    val prepared = new PreparedBronzeMapper(contract, sourceDb)

    val stream = Files.walk(
      Paths.get("data/cdc/phase07/landing")
    )

    val files = try {
      stream.iterator().asScala
        .filter(p => Files.isRegularFile(p))
        .filter(_.toString.endsWith(".ndjson.gz"))
        .toVector
    } finally {
      stream.close()
    }

    require(files.size == 5)

    var checked = 0

    files.foreach { path =>
      BenchmarkBronzeScala
        .decompress(Files.readAllBytes(path))
        .foreach { line =>

          val event = parser.readTree(line)

          val original = mapEvent(event, contract, sourceDb)
          val optimised = prepared.mapEvent(event)

          require(original == optimised)

          checked += 1

          println(s"VERIFIED ${original._1}")
        }
    }

    require(checked == 7)

    println(s"Events verified: $checked")
    println("PREPARED MAPPER VERIFIED")
  }
}
