import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object VerifyLoanHistory {

  def mismatches(left: DataFrame, right: DataFrame): Long =
    left.exceptAll(right).count() +
    right.exceptAll(left).count()

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("VerifyLoanHistory")
      .getOrCreate()

    import spark.implicits._

    try {
      val root = "data/cdc/phase07"

      val history = spark.read
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.ndjson.gz")
        .textFile(s"$root/landing")
        .mapPartitions { lines =>
          val m = ReconcileCdcFixture.mapper()

          lines.map(line =>
            ReconcileCdcFixture.parseDecoded(m, line)
          )
        }
        .toDF()
        .filter(col("table_name") === "loan_applications")
        .cache()

      val inserts = history.filter(col("op") === "c")
      val updates = history.filter(col("op") === "u")

      val chainMismatches = mismatches(
        inserts.select("business_key", "after_image"),
        updates.select(
          col("business_key"),
          col("before_image").as("after_image")
        )
      )

      val latest = history
        .withColumn(
          "rank",
          row_number().over(
            Window.partitionBy("business_key")
              .orderBy(
                col("commit_lsn").desc,
                col("position").desc
              )
          )
        )
        .filter(col("rank") === 1)

      val reference = spark.read
        .option("wholetext", "true")
        .textFile(s"$root/loan-current.json")
        .mapPartitions { lines =>
          val m = ReconcileCdcFixture.mapper()

          lines.map(line =>
            ReconcileCdcFixture.canonical(
              m, m.readTree(line)
            )
          )
        }
        .toDF("after_image")

      val latestMismatches = mismatches(
        latest.select("after_image"),
        reference
      )

      history.select(
        col("op"),
        col("commit_lsn"),
        get_json_object(
          col("after_image"), "$.application_id"
        ).as("application_id"),
        get_json_object(
          col("after_image"), "$.disbursed_at"
        ).as("disbursed_at"),
        get_json_object(
          col("after_image"), "$.disbursement_amount_minor"
        ).as("disbursed_amount")
      ).orderBy("commit_lsn").show(false)

      val historyCount = history.count()
      val insertCount = inserts.count()
      val updateCount = updates.count()
      val latestCount = latest.count()

      println(s"Historical changes: $historyCount")
      println(s"Inserts: $insertCount")
      println(s"Updates: $updateCount")
      println(s"Before/after chain mismatches: $chainMismatches")
      println(s"Latest rows: $latestCount")
      println(s"Latest-state mismatches: $latestMismatches")

      require(
        historyCount == 2 &&
        insertCount == 1 &&
        updateCount == 1 &&
        chainMismatches == 0 &&
        latestCount == 1 &&
        reference.count() == 1 &&
        latestMismatches == 0,
        "LOAN HISTORY VALIDATION FAILED"
      )

      println("LOAN HISTORY VALIDATION PASSED")

    } finally {
      spark.stop()
    }
  }
}
