import org.apache.spark.sql.SparkSession

object InspectIcebergSmoke {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Iceberg Smoke Readback")
      .getOrCreate()

    try {
      import spark.implicits._

      val actual = spark.table("lab.smoke.payments")

      val expected = Seq(
        ("T001", 12500L, java.sql.Date.valueOf("2025-01-03")),
        ("T002", 34000L, java.sql.Date.valueOf("2025-01-03")),
        ("T003", 7600L, java.sql.Date.valueOf("2025-01-04"))
      ).toDF("transaction_id", "amount_minor", "event_date")

      val mismatches = actual.exceptAll(expected)
        .union(expected.exceptAll(actual))
        .count()

      require(mismatches == 0)

      val snapshots = spark.table("lab.smoke.payments.snapshots")

      require(snapshots.count() == 1)

      snapshots.select("snapshot_id", "operation").show(false)

      println(s"Mismatched rows: $mismatches")
      println("Persistent Iceberg read-back successful")

    } finally {
      spark.stop()
    }
  }
}
