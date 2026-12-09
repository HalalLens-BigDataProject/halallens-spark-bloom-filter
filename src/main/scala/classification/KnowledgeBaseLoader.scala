package classification

import scala.jdk.CollectionConverters._

object KnowledgeBaseLoader {

  def loadTerms(
      client: ElasticsearchClient
  ): Vector[String] = {

    val expectedCount =
      client.count(client.knowledgeBaseIndex)

    require(
      expectedCount > 0 && expectedCount <= 10000,
      "Unsupported knowledge base size."
    )

    val body =
      """
      {
        "size": 10000,
        "track_total_hits": true,
        "_source": [
          "ingredient_id",
          "ingredient_name",
          "aliases",
          "e_numbers"
        ],
        "query": {
          "match_all": {}
        }
      }
      """

    val response = client.request(
      "POST",
      s"/${client.knowledgeBaseIndex}/_search",
      Some(body)
    )

    require(
      !response.path("timed_out").asBoolean(true),
      "Knowledge base search timed out."
    )

    require(
      response.path("_shards").path("failed").asInt(-1) == 0,
      "Knowledge base search has failed shards."
    )

    val hits = response
      .path("hits")
      .path("hits")
      .elements()
      .asScala
      .toVector

    require(
      hits.size.toLong == expectedCount &&
      response.path("hits").path("total").path("value")
        .asLong(-1L) == expectedCount,
      "Incomplete knowledge base response."
    )

    val terms = hits.flatMap { hit =>

      val source = hit.path("_source")

      val name =
        source.path("ingredient_name").asText("")

      val aliases = source.path("aliases")
        .elements()
        .asScala
        .map(_.asText())
        .toVector

      val eNumbers = source.path("e_numbers")
        .elements()
        .asScala
        .map(_.asText())
        .toVector

      Vector(name) ++ aliases ++ eNumbers
    }

    val uniqueTerms = terms
      .map(BloomFilterManager.normalize)
      .filter(_.nonEmpty)
      .distinct
      .sorted

    require(
      uniqueTerms.nonEmpty,
      "No valid knowledge base terms."
    )

    println(s"Loaded ingredient records: ${hits.size}")
    println(s"Loaded unique terms: ${uniqueTerms.size}")

    uniqueTerms
  }

  def buildBloomFilter(
      client: ElasticsearchClient,
      falsePositiveProbability: Double = 0.01
  ): BloomFilterManager = {

    val terms = loadTerms(client)

    val bloom = new BloomFilterManager(
      terms.size,
      falsePositiveProbability
    )

    bloom.addAll(terms)

    require(
      terms.forall(bloom.mightContain),
      "Bloom Filter membership validation failed."
    )

    bloom
  }
}
