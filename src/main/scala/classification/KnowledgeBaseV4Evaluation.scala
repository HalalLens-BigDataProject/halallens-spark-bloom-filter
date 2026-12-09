package classification

import java.io.File

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule

import scala.collection.mutable
import scala.util.Random

import org.apache.spark.util.SizeEstimator

object KnowledgeBaseV4Evaluation {

  def main(args: Array[String]): Unit = {

    val client = new ElasticsearchClient(
      knowledgeBaseIndex = "knowledge-base-v4",
      productsIndex = "products-v4"
    )

    require(client.ping())

    val recordCount = client.count("knowledge-base-v4")

    require(recordCount == 3480)

    val knownTerms = KnowledgeBaseLoader.loadTerms(client)

    require(knownTerms.size == 6042)

    val probability = 0.001

    val bloom = new BloomFilterManager(
      knownTerms.size,
      probability
    )

    bloom.addAll(knownTerms)

    val hashSet = mutable.HashSet.from(knownTerms)

    println("\n=== BLOOM FILTER STATISTICS ===")

    bloom.printStatistics()

    val falseNegatives = knownTerms.count(
      term => !bloom.mightContain(term)
    )

    val truePositives = knownTerms.size - falseNegatives

    require(falseNegatives == 0)

    val negativeCount = 1000000

    val random = new Random(42)

    val negativeQueries = mutable.HashSet.empty[String]

    while (negativeQueries.size < negativeCount) {

      val term =
        "evaluation-" +
          java.lang.Long.toHexString(random.nextLong()) +
          "-" +
          java.lang.Long.toHexString(random.nextLong())

      if (!hashSet.contains(term)) {
        negativeQueries.add(term)
      }
    }

    var falsePositives = 0

    negativeQueries.foreach { term =>

      if (bloom.mightContain(term)) {
        falsePositives += 1
      }
    }

    val trueNegatives = negativeCount - falsePositives

    val observedFpr =
      falsePositives.toDouble / negativeCount

    val observedFnr =
      falseNegatives.toDouble / knownTerms.size

    val bloomMemory = SizeEstimator.estimate(bloom)

    val hashSetMemory = SizeEstimator.estimate(hashSet)

    val memoryReduction =
      1.0 - bloomMemory.toDouble / hashSetMemory

    val memoryFactor =
      hashSetMemory.toDouble / bloomMemory

    val result = Map[String, Any](

      "knowledge_base" -> "knowledge-base-v4",

      "knowledge_base_records" -> recordCount,

      "known_terms" -> knownTerms.size,

      "expected_insertions" -> bloom.expectedInsertions,

      "target_false_positive_probability" -> probability,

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

      "memory_reduction_percent" ->
        (memoryReduction * 100.0),

      "memory_reduction_factor" -> memoryFactor,

      "positive_queries" -> knownTerms.size,

      "negative_queries" -> negativeCount,

      "random_seed" -> 42,

      "true_positives" -> truePositives,

      "true_negatives" -> trueNegatives,

      "false_positives" -> falsePositives,

      "false_negatives" -> falseNegatives,

      "observed_false_positive_rate" -> observedFpr,

      "observed_false_positive_rate_percent" ->
        (observedFpr * 100.0),

      "observed_false_negative_rate" -> observedFnr,

      "estimated_false_positive_rate" ->
        bloom.estimatedFalsePositiveRate,

      "theoretical_false_positive_rate" ->
        bloom.theoreticalFalsePositiveRate(knownTerms.size),

      "all_known_terms_present" -> (falseNegatives == 0)
    )

    val mapper = new ObjectMapper()
      .registerModule(DefaultScalaModule)

    val directory = new File("output/evaluation")

    directory.mkdirs()

    val output = new File(
      directory,
      "knowledge-base-v4-bloom-evaluation.json"
    )

    mapper.writerWithDefaultPrettyPrinter()
      .writeValue(output, result)

    println("\n=== FINAL V4 EVALUATION ===")

    println(
      mapper.writerWithDefaultPrettyPrinter()
        .writeValueAsString(result)
    )

    println("\nV4 MEMBERSHIP VALIDATION PASSED")

    println(s"Results saved: ${output.getPath}")
  }
}
