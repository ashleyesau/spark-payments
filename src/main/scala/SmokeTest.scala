import org.apache.spark.sql.SparkSession

object SmokeTest {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Spark Payments Smoke Test")
      .getOrCreate()

    try {
      println(spark.range(100000).count())
    } finally {
      spark.stop()
    }
  }
}
