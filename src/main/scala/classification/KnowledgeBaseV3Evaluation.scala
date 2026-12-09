package classification

import java.io.File
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import scala.jdk.CollectionConverters._

object KnowledgeBaseV3Evaluation {

  def main(args: Array[String]): Unit = {

    val mapper = new ObjectMapper()
      .registerModule(DefaultScalaModule)

    val client = new ElasticsearchClient(
      knowledgeBaseIndex = "knowledge-base-v3"
    )

    require(client.ping())

    val bloom =
      KnowledgeBaseLoader.buildBloomFilter(client, 0.001)

    bloom.printStatistics()

    val matcher = new IngredientMatcher(
      bloom,
      term => client.exactIngredientLookup(term)
    )

    val classifier = new ProductClassifier(
      matcher,
      "80d1e990c6f9a35c6ef58d4b375f61fab84a4e3097677d947ab7db7aee25850f"
    )

    val baseline = mapper.readTree(
      new File(
        "output/evaluation/pre-v3-products.json"
      )
    )

    val products = baseline.elements().asScala.map { node =>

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
        is_test_data = node.path("is_test_data").asBoolean(),
        countries_tags = strings("countries_tags"),
        event_time = text("event_time")
      )

    }.toVector

    require(products.size == 1100)
    require(products.forall(p => !p.is_test_data))

    val startTime = System.nanoTime()

    val results =
      classifier.classifyAll(products)

    val elapsedMs =
      (System.nanoTime() - startTime) / 1000000.0

    mapper.writerWithDefaultPrettyPrinter().writeValue(
      new File(
        "output/evaluation/v3-optimized-evaluation-products.json"
      ),
      results
    )

    println("\n=== V3 CLASSIFICATION COMPLETED ===")

    println(s"Products: ${results.size}")
    println(f"Elapsed time: $elapsedMs%.2f ms")

    results.groupBy(_.halal_status)
      .toSeq
      .sortBy(_._1)
      .foreach {
        case (status, items) =>
          println(s"$status: ${items.size}")
      }

    println("Original product index unchanged.")
  }
}
