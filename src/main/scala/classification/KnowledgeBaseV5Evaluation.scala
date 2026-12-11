package classification

import java.nio.file.{Files, Paths}
import java.util.Random

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule

import org.apache.spark.util.SizeEstimator

object KnowledgeBaseV5Evaluation {

  def main(args: Array[String]): Unit = {

    val client = new ElasticsearchClient(
      baseUrl = "http://127.0.0.1:9201",
      knowledgeBaseIndex = "knowledge-base-v5",
      productsIndex = "products-v5",
      timeoutSeconds = 120
    )

    require(
      client.ping(),
      "Elasticsearch 9 connection failed."
    )

    val version = client.request("GET", "/")
      .path("version")
      .path("number")
      .asText()

    require(version.startsWith("9."))

    val records = client.count("knowledge-base-v5")

    require(records == 3595)

    val terms = KnowledgeBaseLoader.loadTerms(client)

    require(terms.size == 6185)
    require(terms.distinct.size == terms.size)

    val probability = 0.001
    val negativeQueries = 1000000
    val seed = 42L

    val bloom = new BloomFilterManager(
      terms.size,
      probability
    )

    val exact = new HashSetComparator()

    bloom.addAll(terms)
    exact.addAll(terms)

    val truePositives =
      terms.count(bloom.mightContain)

    val falseNegatives =
      terms.size - truePositives

    require(falseNegatives == 0)

    val random = new Random(seed)

    var falsePositives = 0L
    var trueNegatives = 0L

    val generated = scala.collection.mutable.HashSet.empty[String]

    while (generated.size < negativeQueries) {

      val term =
        "absent_" + java.lang.Long.toHexString(random.nextLong())

      if (!exact.contains(term) && generated.add(term)) {

        if (bloom.mightContain(term)) {
          falsePositives += 1
        } else {
          trueNegatives += 1
        }
      }
    }

    require(
      falsePositives + trueNegatives == negativeQueries
    )

    val bloomMemory =
      SizeEstimator.estimate(bloom)

    val hashSetMemory =
      SizeEstimator.estimate(exact)

    val observedFpr =
      falsePositives.toDouble / negativeQueries

    val theoreticalFpr =
      bloom.theoreticalFalsePositiveRate(terms.size)

    val memoryReduction =
      (1.0 - bloomMemory.toDouble / hashSetMemory) * 100.0

    val summary = Map[String, Any](
      "elasticsearch_version" -> version,
      "knowledge_base" -> "knowledge-base-v5",
      "knowledge_base_version" ->
        "924b161d88fbb7fa311a653a9463b259543144e31425e4598adb4fb8e2e8dec1",
      "knowledge_base_records" -> records,
      "known_terms" -> terms.size,
      "expected_insertions" -> terms.size,
      "positive_queries" -> terms.size,
      "negative_queries" -> negativeQueries,
      "target_false_positive_probability" -> probability,
      "true_positives" -> truePositives,
      "true_negatives" -> trueNegatives,
      "false_positives" -> falsePositives,
      "false_negatives" -> falseNegatives,
      "observed_false_positive_rate" -> observedFpr,
      "observed_false_positive_rate_percent" ->
        (observedFpr * 100.0),
      "observed_false_negative_rate" ->
        (falseNegatives.toDouble / terms.size),
      "theoretical_false_positive_rate" -> theoreticalFpr,
      "estimated_false_positive_rate" ->
        bloom.estimatedFalsePositiveRate,
      "bit_size" -> bloom.bitSize,
      "hash_functions" -> bloom.numberOfHashFunctions,
      "set_bits" -> bloom.setBitCount,
      "fill_ratio" -> bloom.fillRatio,
      "theoretical_memory_bytes" ->
        bloom.theoreticalMemoryBytes,
      "allocated_bit_storage_bytes" ->
        bloom.allocatedBitStorageBytes,
      "bloom_estimated_memory_bytes" -> bloomMemory,
      "hashset_estimated_memory_bytes" -> hashSetMemory,
      "memory_reduction_percent" -> memoryReduction,
      "memory_reduction_factor" ->
        (hashSetMemory.toDouble / bloomMemory),
      "random_seed" -> seed,
      "all_known_terms_present" -> (falseNegatives == 0)
    )

    val mapper = new ObjectMapper()
      .registerModule(DefaultScalaModule)

    val output = Paths.get("results/evaluation")

    Files.createDirectories(output)

    mapper.writerWithDefaultPrettyPrinter()
      .writeValue(
        output.resolve(
          "knowledge-base-v5-bloom-evaluation.json"
        ).toFile,
        summary
      )

    println("\n===== KNOWLEDGE BASE V5 EVALUATION =====")

    println(
      mapper.writerWithDefaultPrettyPrinter()
        .writeValueAsString(summary)
    )

    println("\nV5 BLOOM MEMBERSHIP EVALUATION PASSED.")
    println("No Kafka or Elasticsearch writes performed.")
  }
}