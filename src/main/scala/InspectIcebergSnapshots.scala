

import org.apache.spark.sql.{SparkSession, DataFrame}

object InspectIcebergSnapshots {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Iceberg Snapshots and Time Travel")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    val table = "lab.snapshots.payments"

    try {
      spark.sql("CREATE NAMESPACE lab.snapshots")

      spark.sql(s"""
        CREATE TABLE $table (
          transaction_id STRING,
          amount_minor BIGINT,
          status STRING
        )
        USING iceberg
        TBLPROPERTIES (
          'format-version' = '2',
          'write.update.mode' = 'copy-on-write'
        )
      """)

      def snapshotIds(): Set[Long] = {
        spark.table(s"$table.snapshots")
          .select("snapshot_id")
          .collect()
          .map(_.getLong(0))
          .toSet
      }

      def newSnapshot(previous: Set[Long]): Long = {
        val current = snapshotIds()
        val added = current -- previous

        require(previous.subsetOf(current))
        require(added.size == 1)

        added.head
      }

      require(snapshotIds().isEmpty)

      // Snapshot 1: initial payments
      spark.sql(s"""
        INSERT INTO $table VALUES
          ('T001', 12500, 'completed'),
          ('T002', 34000, 'pending')
      """)

      val s1 = newSnapshot(Set.empty[Long])

      // Snapshot 2: append a payment
      spark.sql(s"""
        INSERT INTO $table VALUES
          ('T003', 7600, 'completed')
      """)

      val s2 = newSnapshot(Set(s1))

      // Snapshot 3: update payment status
      spark.sql(s"""
        UPDATE $table
        SET status = 'completed'
        WHERE transaction_id = 'T002'
      """)

      val s3 = newSnapshot(Set(s1, s2))

      val expected1 = Seq(
        ("T001", 12500L, "completed"),
        ("T002", 34000L, "pending")
      ).toDF("transaction_id", "amount_minor", "status")

      val expected2 = Seq(
        ("T001", 12500L, "completed"),
        ("T002", 34000L, "pending"),
        ("T003", 7600L, "completed")
      ).toDF("transaction_id", "amount_minor", "status")

      val expected3 = Seq(
        ("T001", 12500L, "completed"),
        ("T002", 34000L, "completed"),
        ("T003", 7600L, "completed")
      ).toDF("transaction_id", "amount_minor", "status")

      def verify(
        label: String,
        actual: DataFrame,
        expected: DataFrame
      ): Unit = {
        val mismatches = actual.exceptAll(expected)
          .union(expected.exceptAll(actual))
          .count()

        println(s"$label: $mismatches mismatches")
        require(mismatches == 0L)

        actual.orderBy("transaction_id").show(false)
      }

      def atSnapshot(id: Long): DataFrame = {
        spark.read
          .option("snapshot-id", id.toString)
          .table(table)
      }

      verify("Snapshot 1", atSnapshot(s1), expected1)
      verify("Snapshot 2", atSnapshot(s2), expected2)
      verify("Snapshot 3", atSnapshot(s3), expected3)
      verify("Current table", spark.table(table), expected3)

      val snapshots = spark.table(s"$table.snapshots")

      snapshots
        .select("snapshot_id", "parent_id", "operation")
        .orderBy("committed_at")
        .show(false)

      require(snapshots.count() == 3L)

      println("All snapshot validations passed.")

    } finally {
      spark.stop()
    }
  }
}
