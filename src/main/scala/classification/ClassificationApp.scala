package classification

import java.io.File

import com.typesafe.config.ConfigFactory

import com.fasterxml.jackson.core.`type`.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule

import org.apache.spark.sql.SparkSession

object ClassificationApp {

  def main(args: Array[String]): Unit = {

    val config = ConfigFactory
      .parseFile(new File("config/application.conf"))
      .resolve()
      .getConfig("halallens")

    val mapper = new ObjectMapper()
      .registerModule(DefaultScalaModule)

    val spark = SparkSession.builder()
      .appName(
        config.getString("spark.app-name")
      )
      .master(
        config.getString("spark.master")
      )
      .config("spark.ui.enabled", "false")
      .config(
        "spark.sql.shuffle.partitions",
        config.getInt(
          "spark.shuffle-partitions"
        ).toString
      )
      .getOrCreate()

    try {

      spark.sparkContext.setLogLevel(
        config.getString("spark.log-level")
      )

      import spark.implicits._

      println(
        "\nHalalLens Local Classification Pipeline"
      )

      val reference = mapper.readValue(
        new File(
          config.getString(
            "data.ingredient-reference-file"
          )
        ),
        classOf[IngredientReference]
      )

      val bloomTerms = mapper.readValue(
        new File(
          config.getString(
            "data.bloom-filter-file"
          )
        ),
        new TypeReference[Vector[String]]() {}
      )

      require(
        bloomTerms.nonEmpty,
        "Bloom Filter input is empty."
      )

      require(
        bloomTerms == reference.flagged_terms,
        "Bloom Filter and reference files do not match."
      )

      require(
        bloomTerms.distinct.size == bloomTerms.size,
        "Duplicate Bloom Filter terms."
      )

      require(
        reference.total_known_terms ==
          reference.known_terms.size,
        "Invalid known terms count."
      )

      require(
        reference.total_flagged_terms ==
          bloomTerms.size,
        "Invalid flagged terms count."
      )

      require(
        bloomTerms.forall(
          reference.known_terms.contains
        ),
        "Flagged terms missing from reference."
      )

      val bloom = new BloomFilterManager(

        bloomTerms.size,

        config.getDouble(
          "bloom-filter.false-positive-probability"
        )
      )

      bloom.addAll(bloomTerms)

      require(
        bloomTerms.forall(bloom.mightContain),
        "Bloom Filter membership validation failed."
      )

      println("\nBloom Filter Statistics")

      bloom.printStatistics()

      val elasticsearch =
        new ElasticsearchClient(

          baseUrl = config.getString(
            "elasticsearch.url"
          ),

          knowledgeBaseIndex = config.getString(
            "elasticsearch.knowledge-base-index"
          ),

          productsIndex = config.getString(
            "elasticsearch.products-index"
          ),

          timeoutSeconds = config.getInt(
            "elasticsearch.timeout-seconds"
          )
        )

      require(
        elasticsearch.ping(),
        "Elasticsearch connection failed."
      )

      println(
        "\nConnected to Elasticsearch."
      )

      val matcher = new IngredientMatcher(

        bloom,

        reference.known_terms,

        elasticsearch.exactIngredientLookup
      )

      val classifier = new ProductClassifier(

        matcher,

        reference.knowledge_base_version,

        allowTestClassifications = true
      )

      val products = spark.read
        .option("multiLine", "true")
        .option("mode", "FAILFAST")
        .json(
          config.getString(
            "data.products-file"
          )
        )
        .as[ProductInput]
        .collect()
        .toVector

      require(
        products.forall(_.is_test_data),
        "Local classification accepts test data only."
      )

      println(
        s"\nLoaded ${products.size} products."
      )

      val results =
        classifier.classifyAll(products)

      val resultDF =
        spark.createDataset(results)

      println("\nClassification Results")

      resultDF.select(
        "product_id",
        "product_name",
        "halal_status",
        "ingredient_count",
        "flagged_count",
        "exact_lookup_count",
        "processing_time_ms"
      ).show(100, false)

      println("\nClassification Distribution")

      resultDF
        .groupBy("halal_status")
        .count()
        .show(false)

      val indexer =
        new ProductIndexer(elasticsearch)

      println("\nIndexing Product Results")

      indexer.indexProducts(results)

      println(
        "\nLocal classification pipeline completed."
      )

    } finally {

      spark.stop()
    }
  }
}