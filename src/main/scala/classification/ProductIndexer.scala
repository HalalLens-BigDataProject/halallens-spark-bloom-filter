package classification

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule

final class ProductIndexer(
    val client: ElasticsearchClient
) {

  private val mapper =
    new ObjectMapper()
      .registerModule(DefaultScalaModule)

  def documentId(product: ProductResult): String = {

    require(
      product.product_id != null &&
      product.product_id.nonEmpty,
      "Missing product ID."
    )

    if (product.is_test_data)
      "test-" + product.product_id
    else if (product.source == "scan")
      "scan-" + product.request_id
    else
      "product-" + product.product_id
  }

  def indexProduct(
      product: ProductResult
  ): Unit = {

    indexProducts(Seq(product))
  }

  def indexProducts(
      products: Seq[ProductResult]
  ): Unit = {

    products.grouped(200).foreach { group =>

      val body = group.flatMap { product =>

        val action = mapper.writeValueAsString(
          Map(
            "index" -> Map(
              "_index" -> client.productsIndex,
              "_id" -> documentId(product)
            )
          )
        )

        val document =
          mapper.writeValueAsString(product)

        Seq(action, document)

      }.mkString("\n") + "\n"

      val response = client.request(
        "POST",
        "/_bulk?refresh=wait_for",
        Some(body)
      )

      require(
        !response.path("errors").asBoolean(true),
        "Bulk indexing failed: " + response.toString
      )

      require(
        response.path("items").size() == group.size,
        "Incomplete bulk response."
      )

      println(
        s"Successfully indexed ${group.size} products."
      )
    }
  }
}
