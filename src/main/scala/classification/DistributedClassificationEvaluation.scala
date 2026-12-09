package classification

import java.io.File
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.spark.sql.SparkSession
import scala.jdk.CollectionConverters._

object DistributedClassificationEvaluation {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("HalalLens Distributed Evaluation")
      .master("local[*]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val mapper = new ObjectMapper()
        .registerModule(DefaultScalaModule)

      val client = new ElasticsearchClient(
        knowledgeBaseIndex = "knowledge-base-v1"
      )

      val bloom =
        KnowledgeBaseLoader.buildBloomFilter(client)

      val broadcastBloom =
        spark.sparkContext.broadcast(bloom)

      val baseline = mapper.readTree(
        new File(
          "output/evaluation/pilot-baseline-products.json"
        )
      )

      val nodes =
        baseline.elements().asScala.toVector

      require(nodes.size == 100)

      val messages = nodes.map { node =>

        def text(field: String): String =
          node.path(field).asText(null)

        def strings(field: String): Seq[String] =
          node.path(field)
            .elements()
            .asScala
            .map(_.asText())
            .toVector

        ProductInput(
          request_id = text("request_id"),
          product_id = text("product_id"),
          barcode = text("barcode"),
          product_name = text("product_name"),
          brand = text("brand"),
          ingredients_text = text("ingredients_text"),
          ingredients = strings("ingredients"),
          additives = strings("additives"),
          source = text("source"),
          created_at = text("created_at"),
          is_test_data = false,
          countries_tags = strings("countries_tags"),
          event_time = text("event_time")
        )
      }

      val expected = nodes.map { node =>

        node.path("product_id").asText() ->
          node.path("halal_status").asText()

      }.toMap

      val version =
        "3702f8c7e0f682ba50959d1c692e3ffae7" +
        "cdfa85939339126890c95a1fd26c40"

      val start = System.nanoTime()

      val distributedResults =
        spark.sparkContext
          .parallelize(messages, 4)
          .mapPartitionsWithIndex {
            (partitionId, products) =>

              val localClient =
                new ElasticsearchClient(
                  knowledgeBaseIndex = "knowledge-base-v1"
                )

              val matcher = new IngredientMatcher(
                broadcastBloom.value,
                term => localClient.exactIngredientLookup(term)
              )

              val classifier =
                new ProductClassifier(matcher, version)

              products.map { product =>

                (
                  partitionId,
                  classifier.classify(product)
                )
              }

          }.collect().toVector

      val elapsed =
        (System.nanoTime() - start) / 1000000.0

      val results =
        distributedResults.map(_._2)

      require(results.size == 100)

      val actual = results.map { result =>

        result.product_id -> result.halal_status

      }.toMap

      require(actual == expected)

      require(
        results.map(_.exact_lookup_count).sum == 531
      )

      require(
        results.map(_.avoided_lookup_count).sum == 1280
      )

      require(
        results.map(_.bloom_false_positives).sum == 10
      )

      println("\n=== DISTRIBUTED EVALUATION ===")

      distributedResults.groupBy(_._1)
        .toSeq
        .sortBy(_._1)
        .foreach {
          case (partition, items) =>
            println(
              s"Partition $partition: ${items.size} products"
            )
        }

      println(s"Total products: ${results.size}")
      println("Classification agreement: 100%")

      println(
        s"Exact lookups: ${results.map(_.exact_lookup_count).sum}"
      )

      println(
        s"Avoided lookups: ${results.map(_.avoided_lookup_count).sum}"
      )

      println(
        s"False positives: ${results.map(_.bloom_false_positives).sum}"
      )

      println(f"Elapsed time: $elapsed%.2f ms")

      mapper.writerWithDefaultPrettyPrinter()
        .writeValue(
          new File(
            "output/evaluation/distributed-evaluation.json"
          ),
          results
        )

      broadcastBloom.destroy()

      println("Distributed evaluation passed.")
      println("No Kafka or Elasticsearch writes performed.")

    } finally {

      spark.stop()
    }
  }
}
