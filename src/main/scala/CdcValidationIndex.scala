import java.nio.charset.StandardCharsets
import java.security.MessageDigest

import scala.collection.mutable

object CdcValidationIndex {

  case class LandedObject(
      number: Int,
      key: String,
      path: String,
      table: String,
      eventDate: String,
      firstLsn: Long,
      lastLsn: Long
  )

  case class ObjectSummary(
      number: Int,
      lsns: Array[Long],
      positions: Array[Int],
      sizes: Array[Int],
      ops: Array[Byte],
      hashes: Array[Long]
  ) {
    def length: Int = lsns.length
  }

  case class Summary(
      objects: Int,
      eventsRead: Long,
      uniqueEvents: Long,
      duplicates: Long,
      transactions: Int,
      incomplete: Int,
      byTable: Map[String, (Long, Long)]
  )

  private final class Transaction(val size: Int) {
    val hashes = new Array[Long](size)
    val holders = Array.fill(size)(-1)

    var inconsistent = false
  }

  final class Index(
      objects: Vector[LandedObject],
      tables: Vector[String]
  ) {

    require(objects.map(_.key) == objects.map(_.key).sorted)

    require(objects.zipWithIndex.forall {
      case (obj, i) => obj.number == i
    })

    private val transactions =
      mutable.Map.empty[Long, Transaction]

    private val counts =
      tables.map(table => table -> Array(0L, 0L)).toMap

    private var eventsRead = 0L
    private var uniqueEvents = 0L
    private var duplicates = 0L
    private var nextObject = 0

    def add(block: ObjectSummary): Unit = {

      require(block.number == nextObject)

      require(
        block.positions.length == block.length &&
        block.sizes.length == block.length &&
        block.ops.length == block.length &&
        block.hashes.length == block.length
      )

      val obj = objects(block.number)

      var i = 0

      while (i < block.length) {

        val lsn = block.lsns(i)
        val position = block.positions(i)
        val size = block.sizes(i)
        val op = block.ops(i).toInt
        val hash = block.hashes(i)

        require(lsn >= 0)
        require(size >= 1 && size <= 10000000)
        require(position >= 0 && position < size)
        require(op == 0 || op == 1)

        eventsRead += 1L

        val tx = transactions.getOrElseUpdate(
          lsn,
          new Transaction(size)
        )

        if (tx.size != size) {

          tx.inconsistent = true

        } else {

          val holder = tx.holders(position)

          if (holder == -1) {

            tx.holders(position) = block.number
            tx.hashes(position) = hash

            counts(obj.table)(op) += 1L
            uniqueEvents += 1L

          } else if (tx.hashes(position) != hash) {

            throw new IllegalArgumentException(
              s"CONFLICTING_DUPLICATE: $lsn/$position"
            )

          } else {

            duplicates += 1L
          }
        }

        i += 1
      }

      nextObject += 1
    }

    private def incompleteLsns: Vector[Long] = {

      transactions.iterator.collect {
        case (lsn, tx)
            if tx.inconsistent || tx.holders.contains(-1) =>
          lsn
      }.toVector.sorted
    }

    def requireComplete(): Unit = {

      require(nextObject == objects.length)

      val incomplete = incompleteLsns

      require(
        incomplete.isEmpty,
        s"INCOMPLETE_TRANSACTIONS: ${incomplete.mkString(",")}"
      )
    }

    def holderOf(lsn: Long, position: Int): LandedObject = {

      val tx = transactions(lsn)
      val holder = tx.holders(position)

      require(holder >= 0)

      objects(holder)
    }

    def summary(): Summary = {

      require(nextObject == objects.length)

      Summary(
        objects.length,
        eventsRead,
        uniqueEvents,
        duplicates,
        transactions.size,
        incompleteLsns.size,
        counts.iterator.map {
          case (table, c) => table -> (c(0), c(1))
        }.toMap
      )
    }

    def digests(): (String, String) = {

      requireComplete()

      val identity = MessageDigest.getInstance("SHA-256")
      val content = MessageDigest.getInstance("SHA-256")

      val sortedLsns = transactions.keys.toVector.sorted

      tables.sorted.foreach { table =>

        sortedLsns.foreach { lsn =>

          val tx = transactions(lsn)

          var position = 0

          while (position < tx.size) {

            val holder = objects(tx.holders(position))

            if (holder.table == table) {

              val key =
                s"$table\t$lsn\t$position\t${holder.key}"

              identity.update(
                (key + "\n").getBytes(StandardCharsets.US_ASCII)
              )

              val hash = CdcContentHash.hex(
                tx.hashes(position)
              )

              content.update(
                (key + "\t" + hash + "\n")
                  .getBytes(StandardCharsets.US_ASCII)
              )
            }

            position += 1
          }
        }
      }

      def hex(bytes: Array[Byte]): String =
        bytes.map(b => f"${b & 255}%02x").mkString

      (hex(identity.digest()), hex(content.digest()))
    }
  }

  def main(args: Array[String]): Unit = {

    val tables = Vector(
      "merchant_transactions",
      "merchants"
    )

    val objects = Vector(
      LandedObject(
        0, "a-payment", "", tables(0), "", 42L, 42L
      ),
      LandedObject(
        1, "b-payment-copy", "", tables(0), "", 42L, 42L
      ),
      LandedObject(
        2, "c-merchant", "", tables(1), "", 42L, 42L
      )
    )

    def one(
        number: Int,
        position: Int,
        size: Int,
        hash: Long
    ): ObjectSummary = {

      ObjectSummary(
        number,
        Array(42L),
        Array(position),
        Array(size),
        Array[Byte](0),
        Array(hash)
      )
    }

    def expectReject(label: String)(body: => Unit): Unit = {

      var rejected = false

      try {
        body
      } catch {
        case e: IllegalArgumentException
            if e.getMessage.contains(label) =>
          rejected = true
      }

      require(rejected, s"Expected rejection: $label")

      println(s"$label: VERIFIED")
    }

    val clean = new Index(objects, tables)

    clean.add(one(0, 0, 2, 7L))
    clean.add(one(1, 0, 2, 7L))
    clean.add(one(2, 1, 2, 9L))

    clean.requireComplete()

    val result = clean.summary()

    require(result.eventsRead == 3)
    require(result.uniqueEvents == 2)
    require(result.duplicates == 1)
    require(result.transactions == 1)
    require(result.incomplete == 0)

    require(clean.holderOf(42L, 0).key == "a-payment")

    require(result.byTable(tables(0)) == (1L, 0L))
    require(result.byTable(tables(1)) == (1L, 0L))

    val (identity, content) = clean.digests()

    require(
      identity ==
        "42507966a386b20be3bc0e95892bc4ae291b3d8e89f89cc6212b93ca2f0bb267"
    )

    require(
      content ==
        "96f12e826f2d342ef962f5f01b8112a335be907e84c08c431c1198b941f064ba"
    )

    println("EQUAL DUPLICATE AND FIRST HOLDER: VERIFIED")
    println("CROSS-TABLE TRANSACTION COMPLETENESS: VERIFIED")
    println("REFERENCE DIGESTS: VERIFIED")

    expectReject("CONFLICTING_DUPLICATE") {

      val index = new Index(objects, tables)

      index.add(one(0, 0, 2, 7L))
      index.add(one(1, 0, 2, 8L))
    }

    expectReject("INCOMPLETE_TRANSACTIONS") {

      val index = new Index(objects, tables)

      index.add(one(0, 0, 2, 7L))
      index.add(one(1, 0, 2, 7L))

      index.add(ObjectSummary(
        2,
        Array.empty[Long],
        Array.empty[Int],
        Array.empty[Int],
        Array.empty[Byte],
        Array.empty[Long]
      ))

      index.requireComplete()
    }

    expectReject("INCOMPLETE_TRANSACTIONS") {

      val index = new Index(objects, tables)

      index.add(one(0, 0, 2, 7L))
      index.add(one(1, 0, 3, 7L))
      index.add(one(2, 1, 2, 9L))

      index.requireComplete()
    }

    println("COMPACT VALIDATION INDEX VERIFIED")
  }
}
