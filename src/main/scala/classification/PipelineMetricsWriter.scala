package classification

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.{Duration, Instant}

import com.fasterxml.jackson.databind.ObjectMapper

object PipelineMetricsWriter {

  private val mapper = new ObjectMapper()

  private val client = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(10))
    .build()

  def write(
    baseUrl: String,
    productsIndex: String,
    runId: String,
    batchId: Long,
    knowledgeBaseVersion: String,
    productCount: Long,
    exactLookups: Long,
    avoidedLookups: Long,
    falsePositives: Long,
    elapsedMs: Double,
    isTestData: Boolean
  ): Unit = {

    val totalQueries = exactLookups + avoidedLookups

    val knownNegatives = avoidedLookups + falsePositives

    val document = mapper.createObjectNode()

    document.put("metric_type", "micro_batch")
    document.put("pipeline_stage", "classification")
    document.put("classification_version", "5.0")
    document.put("knowledge_base_version", knowledgeBaseVersion)
    document.put("timestamp", Instant.now().toString)
    document.put("run_id", runId)
    document.put("batch_id", batchId)
    document.put("products_count", productCount)
    document.put("classified_count", productCount)
    document.put("indexed_count", productCount)
    document.put("candidate_queries", totalQueries)
    document.put("exact_lookup_count", exactLookups)
    document.put("avoided_lookup_count", avoidedLookups)
    document.put("bloom_false_positives", falsePositives)
    document.put("batch_duration_ms", elapsedMs)
    document.put("is_test_data", isTestData)
    document.put("source", productsIndex)

    if (totalQueries > 0) {
      document.put(
        "lookup_reduction_percent",
        avoidedLookups.toDouble / totalQueries * 100.0
      )
    }

    if (knownNegatives > 0) {
      document.put(
        "false_positive_rate_percent",
        falsePositives.toDouble / knownNegatives * 100.0
      )
    }

    if (elapsedMs > 0) {
      document.put(
        "products_per_second",
        productCount.toDouble * 1000.0 / elapsedMs
      )
    }

    val id = s"$runId-$batchId"

    val request = HttpRequest.newBuilder()
      .uri(
        URI.create(
          baseUrl.stripSuffix("/") +
          s"/pipeline_metrics/_doc/$id"
        )
      )
      .timeout(Duration.ofSeconds(30))
      .header("Content-Type", "application/json")
      .PUT(
        HttpRequest.BodyPublishers.ofString(
          mapper.writeValueAsString(document),
          StandardCharsets.UTF_8
        )
      )
      .build()

    val response = client.send(
      request,
      HttpResponse.BodyHandlers.ofString()
    )

    if (response.statusCode() < 200 ||
        response.statusCode() >= 300) {

      throw new IllegalStateException(
        s"Pipeline metrics indexing failed: ${response.body()}"
      )
    }

    println(s"Pipeline metrics indexed: $id")
  }
}