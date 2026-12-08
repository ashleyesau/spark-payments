import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import org.bouncycastle.crypto.digests.Blake2bDigest

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import scala.collection.JavaConverters._

object CdcContentHash {

  private val clockFields = Set("ts_ms", "ingested_at")
  private val hexDigits = "0123456789abcdef"

  private def writeString(
      value: String,
      out: java.lang.StringBuilder
  ): Unit = {

    out.append('"')

    value.foreach {
      case '"'  => out.append("\\\"")
      case '\\' => out.append("\\\\")
      case '\b' => out.append("\\b")
      case '\f' => out.append("\\f")
      case '\n' => out.append("\\n")
      case '\r' => out.append("\\r")
      case '\t' => out.append("\\t")

      case c if c < ' ' || c > '~' =>
        val code = c.toInt

        out.append('\\').append('u')
        out.append(hexDigits.charAt((code >>> 12) & 15))
        out.append(hexDigits.charAt((code >>> 8) & 15))
        out.append(hexDigits.charAt((code >>> 4) & 15))
        out.append(hexDigits.charAt(code & 15))

      case c => out.append(c)
    }

    out.append('"')
  }

  private def write(
      node: JsonNode,
      out: java.lang.StringBuilder,
      root: Boolean
  ): Unit = {

    if (node.isObject) {

      val keys = node.fieldNames().asScala
        .filterNot(key => root && clockFields.contains(key))
        .toVector
        .sorted

      out.append('{')

      keys.zipWithIndex.foreach { case (key, i) =>
        if (i > 0) out.append(',')

        writeString(key, out)
        out.append(':')
        write(node.get(key), out, false)
      }

      out.append('}')

    } else if (node.isArray) {

      out.append('[')

      node.elements().asScala.zipWithIndex.foreach {
        case (value, i) =>
          if (i > 0) out.append(',')
          write(value, out, false)
      }

      out.append(']')

    } else if (node.isTextual) {
      writeString(node.textValue(), out)

    } else if (node.isIntegralNumber) {
      out.append(node.bigIntegerValue().toString)

    } else if (node.isBoolean) {
      out.append(node.booleanValue())

    } else if (node.isNull) {
      out.append("null")

    } else {
      throw new IllegalArgumentException(
        s"Unsupported CDC value: $node"
      )
    }
  }

  def canonical(event: JsonNode): String = {
    require(event.isObject)

    val out = new java.lang.StringBuilder(1024)
    write(event, out, true)
    out.toString
  }

  def hex(value: Long): String = {
    val raw = java.lang.Long.toHexString(value)
    ("0" * (16 - raw.length)) + raw
  }

  def main(args: Array[String]): Unit = {

    val parser = new ObjectMapper()
    val vectors = parser.readTree(
      Files.readAllBytes(Paths.get(args(0)))
    )

    val hasher = new CdcContentHasher()

    vectors.elements().asScala.zipWithIndex.foreach {
      case (vector, i) =>

        val event = vector.get("event")

        require(
          canonical(event) == vector.get("canonical").textValue(),
          s"Canonical JSON mismatch: vector $i"
        )

        val actual = hex(hasher.hash(event))
        val expected = vector.get("expected").textValue()

        require(
          actual == expected,
          s"Hash mismatch: vector $i: $actual != $expected"
        )

        println(s"Vector $i: $actual VERIFIED")
    }

    println(s"CONTENT HASH PARITY VERIFIED: ${vectors.size()} vectors")
  }
}

final class CdcContentHasher {

  private val digest = new Blake2bDigest(64)
  private val output = new Array[Byte](8)

  def hash(event: JsonNode): Long = {

    val bytes = CdcContentHash.canonical(event)
      .getBytes(StandardCharsets.US_ASCII)

    digest.reset()
    digest.update(bytes, 0, bytes.length)

    require(digest.doFinal(output, 0) == 8)

    ByteBuffer.wrap(output).getLong()
  }
}
