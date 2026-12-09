package classification

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper

import scala.jdk.CollectionConverters._

final class ElasticsearchClient(
    val baseUrl: String = "http://127.0.0.1:9200",
    val knowledgeBaseIndex: String = "knowledge-base-v1",
    val productsIndex: String = "products",
    val timeoutSeconds: Int = 30
) {

  private val mapper = new ObjectMapper()

  private val client = HttpClient.newBuilder()
    .connectTimeout(
      Duration.ofSeconds(timeoutSeconds.toLong)
    )
    .build()

  private val normalizedUrl =
    baseUrl.stripSuffix("/")

  def request(
      method: String,
      endpoint: String,
      body: Option[String] = None
  ): JsonNode = {

    val builder = HttpRequest.newBuilder()
      .uri(
        URI.create(s"$normalizedUrl$endpoint")
      )
      .timeout(
        Duration.ofSeconds(timeoutSeconds.toLong)
      )
      .header("Accept", "application/json")

    body match {

      case Some(content) =>

        builder.header(
          "Content-Type",
          "application/json"
        )

        builder.method(
          method,
          HttpRequest.BodyPublishers.ofString(content)
        )

      case None =>

        builder.method(
          method,
          HttpRequest.BodyPublishers.noBody()
        )
    }

    val response = client.send(
      builder.build(),
      HttpResponse.BodyHandlers.ofString()
    )

    if (
      response.statusCode() < 200 ||
      response.statusCode() >= 300
    ) {

      throw new RuntimeException(
        s"Elasticsearch HTTP ${response.statusCode()}: " +
          response.body()
      )
    }

    mapper.readTree(response.body())
  }

  def ping(): Boolean = {

    request("GET", "/")
      .has("version")
  }

  def count(index: String): Long = {

    request(
      "GET",
      s"/$index/_count"
    ).path("count").asLong()
  }

  private def parseEvidence(
      node: JsonNode
  ): Seq[Evidence] = {

    node.elements().asScala.map { item =>

      Evidence(
        title = item.path("title").asText(),
        source = item.path("source").asText(),
        url = item.path("url").asText(),
        description = item.path("description").asText()
      )

    }.toVector
  }

  private def parseIngredient(
      node: JsonNode
  ): IngredientRecord = {

    IngredientRecord(

      ingredient_id =
        node.path("ingredient_id").asText(),

      ingredient_name =
        node.path("ingredient_name").asText(),

      classification =
        node.path("classification").asText(),

      origin =
        node.path("origin").asText("unknown"),

      reason =
        node.path("reason").asText(),

      evidence =
        parseEvidence(node.path("evidence")),

      requires_verification =
        node.path("requires_verification").asBoolean(true),

      is_verified =
        node.path("is_verified").asBoolean(false)
    )
  }

  def exactIngredientLookup(
      ingredient: String
  ): Option[IngredientRecord] = {

    val normalized =
      BloomFilterManager.normalize(ingredient)

    if (normalized.isEmpty) {

      return None
    }

    val body = mapper.createObjectNode()

    body.put("size", 2)

    val boolQuery = body
      .putObject("query")
      .putObject("bool")

    boolQuery.put(
      "minimum_should_match",
      1
    )

    val should = boolQuery.putArray("should")

    Seq(
      "ingredient_name",
      "aliases",
      "e_numbers"
    ).foreach { field =>

      should
        .addObject()
        .putObject("term")
        .put(field, normalized)
    }

    val response = request(
      "POST",
      s"/$knowledgeBaseIndex/_search",
      Some(mapper.writeValueAsString(body))
    )

    if (
      response.path("timed_out").asBoolean() ||
      response.path("_shards").path("failed").asInt() > 0
    ) {

      throw new RuntimeException(
        "Incomplete Elasticsearch search response."
      )
    }

    val hits = response
      .path("hits")
      .path("hits")

    if (hits.size() == 0) {

      None

    } else if (hits.size() > 1) {

      throw new IllegalStateException(
        s"Conflicting ingredient records: $normalized"
      )

    } else {

      Some(
        parseIngredient(
          hits.get(0).path("_source")
        )
      )
    }
  }
}
