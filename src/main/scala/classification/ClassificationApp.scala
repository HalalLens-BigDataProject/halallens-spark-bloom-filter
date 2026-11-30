package classification

import org.apache.spark.sql.SparkSession

object ClassificationApp {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("HalalLens Classification")
      .master("local[*]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    try {

      spark.sparkContext.setLogLevel("WARN")

      println("HalalLens Spark environment initialized.")
      println(s"Spark version: ${spark.version}")

      val ingredients = spark.read
        .option("multiLine", "true")
        .json("data/ingredient-reference.json")

      ingredients
        .select(
          "total_ingredients",
          "total_known_terms",
          "total_flagged_terms"
        )
        .show(false)

      println("Spark environment validation completed.")

    } finally {

      spark.stop()

    }
  }
}