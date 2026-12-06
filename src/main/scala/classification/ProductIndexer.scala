package classification

import java.net.URLEncoder
import java.nio.charset.StandardCharsets

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule

final class ProductIndexer(
    val client: ElasticsearchClient
) {

  private val mapper =
    new ObjectMapper()
      .registerModule(DefaultScalaModule)

  private def documentId(
      product: ProductResult
  ): String = {

    val prefix =

      if (product.is_test_data) {

        "test-"

      } else {

        "product-"
      }

    require(
      product.request_id.nonEmpty,
      "Request ID must not be empty."
    )

    prefix + product.request_id
  }

  def indexProduct(
      product: ProductResult
  ): Unit = {

    val id = URLEncoder.encode(
      documentId(product),
      StandardCharsets.UTF_8
    ).replace("+", "%20")

    val body =
      mapper.writeValueAsString(product)

    val response = client.request(

      "PUT",

      s"/${client.productsIndex}/_doc/$id?refresh=wait_for",

      Some(body)
    )

    val result =
      response.path("result").asText()

    if (
      result != "created" &&
      result != "updated"
    ) {

      throw new RuntimeException(
        s"Unexpected indexing result: $result"
      )
    }

    println(
      s"Indexed ${product.product_id}: $result"
    )
  }

  def indexProducts(
      products: Seq[ProductResult]
  ): Unit = {

    products.foreach(indexProduct)

    println(
      s"Successfully indexed ${products.size} products."
    )
  }
}