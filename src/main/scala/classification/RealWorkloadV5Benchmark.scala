package classification

import java.io.File
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import scala.jdk.CollectionConverters._
import scala.collection.mutable
import org.apache.spark.util.SizeEstimator

object RealWorkloadV5Benchmark {

  def main(args: Array[String]): Unit = {

    val mapper = new ObjectMapper()
      .registerModule(DefaultScalaModule)

    val client = new ElasticsearchClient(
      baseUrl = "http://127.0.0.1:9201",
      knowledgeBaseIndex = "knowledge-base-v5",
      productsIndex = "products-v5",
      timeoutSeconds = 120
    )

    require(client.ping())

    val response = client.request(
      "POST",
      "/knowledge-base-v5/_search",
      Some(
        """{"size":10000,"track_total_hits":true,"query":{"match_all":{}}}"""
      )
    )

    require(!response.path("timed_out").asBoolean())
    require(response.path("_shards").path("failed").asInt() == 0)

    val records = response.path("hits")
      .path("hits")
      .elements()
      .asScala
      .toVector

    require(records.size == 3595)

    val knownTerms = records.flatMap { hit =>

      val source = hit.path("_source")

      val name =
        source.path("ingredient_name").asText()

      val aliases =
        source.path("aliases")
          .elements().asScala.map(_.asText()).toVector

      val numbers =
        source.path("e_numbers")
          .elements().asScala.map(_.asText()).toVector

      Seq(name) ++ aliases ++ numbers

    }.map(BloomFilterManager.normalize)
      .filter(_.nonEmpty)
      .distinct

    require(knownTerms.size == 6185)

    val bloomStart = System.nanoTime()

    val bloom = new BloomFilterManager(
      knownTerms.size,
      0.001
    )

    bloom.addAll(knownTerms)

    val bloomBuildMs =
      (System.nanoTime() - bloomStart) / 1000000.0

    val hashStart = System.nanoTime()

    val hashSet =
      mutable.HashSet.from(knownTerms)

    val hashBuildMs =
      (System.nanoTime() - hashStart) / 1000000.0

    require(knownTerms.forall(bloom.mightContain))

    val products = mapper.readTree(
      new File(
        "output/evaluation/v5-benchmark-products.json"
      )
    )

    val queries = products.elements().asScala.flatMap { p =>

      val ingredients = p.path("ingredients")
        .elements().asScala.map(_.asText()).toVector

      val additives = p.path("additives")
        .elements().asScala.map(_.asText()).toVector

      (ingredients ++ additives)
        .map(IngredientNormalizer.normalize)
        .filter(_.nonEmpty)
        .distinct
        .flatMap(IngredientNormalizer.candidates)

    }.toVector

    require(products.size() == 100)
    require(queries.nonEmpty)

    println(s"Known terms: ${knownTerms.size}")
    println(s"Real workload queries: ${queries.size}")

    val bloomMemory = SizeEstimator.estimate(bloom)
    val hashMemory = SizeEstimator.estimate(hashSet)

    println(s"Bloom estimated memory: $bloomMemory bytes")
    println(s"HashSet estimated memory: $hashMemory bytes")

    val strategies = Vector(
      "elasticsearch-only",
      "bloom-elasticsearch",
      "hashset-elasticsearch"
    )

    def shouldLookup(
        strategy: String,
        term: String
    ): Boolean = {

      strategy match {

        case "elasticsearch-only" => true

        case "bloom-elasticsearch" =>
          bloom.mightContain(term)

        case "hashset-elasticsearch" =>
          hashSet.contains(term)
      }
    }

    println("Warming up...")

    queries.take(30).foreach { term =>

      bloom.mightContain(term)
      hashSet.contains(term)
      client.exactIngredientLookup(term)
    }

    println("Building exact reference results...")

    val expected = queries.map { term =>

      client.exactIngredientLookup(term)
        .map(_.ingredient_id)
    }

    val output =
      Vector.newBuilder[Map[String, Any]]

    for (repetition <- 1 to 5) {

      val orderedStrategies =
        strategies.drop((repetition - 1) % strategies.size) ++
        strategies.take((repetition - 1) % strategies.size)

      orderedStrategies.foreach { strategy =>

        var requests = 0

        val start = System.nanoTime()

        val actual = queries.map { term =>

          if (shouldLookup(strategy, term)) {

            requests += 1

            client.exactIngredientLookup(term)
              .map(_.ingredient_id)

          } else {

            None
          }
        }

        val elapsed =
          (System.nanoTime() - start) / 1000000.0

        val incorrect = actual.zip(expected).count {
          case (a, e) => a != e
        }

        var tp = 0
        var tn = 0
        var fp = 0
        var fn = 0

        queries.zip(expected).foreach {
          case (term, reference) =>

            val predicted =
              shouldLookup(strategy, term)

            val exists = reference.nonEmpty

            if (predicted && exists) tp += 1
            else if (!predicted && !exists) tn += 1
            else if (predicted && !exists) fp += 1
            else fn += 1
        }

        val avoided = queries.size - requests

        val fpr =
          if (fp + tn == 0) 0.0
          else fp.toDouble / (fp + tn)

        val fnr =
          if (fn + tp == 0) 0.0
          else fn.toDouble / (fn + tp)

        val memory = strategy match {

          case "bloom-elasticsearch" => bloomMemory
          case "hashset-elasticsearch" => hashMemory
          case _ => 0L
        }

        val buildMs = strategy match {

          case "bloom-elasticsearch" => bloomBuildMs
          case "hashset-elasticsearch" => hashBuildMs
          case _ => 0.0
        }

        val result = Map[String, Any](
          "strategy" -> strategy,
          "elasticsearch_version" -> "9.6.0",
          "knowledge_base" -> "knowledge-base-v5",
          "knowledge_base_version" -> "924b161d88fbb7fa311a653a9463b259543144e31425e4598adb4fb8e2e8dec1",
          "source_index" -> "products-v4",
          "sample_seed" -> 42,
          "target_false_positive_probability" -> 0.001,
          "repetition" -> repetition,
          "dataset_size" -> 100,
          "known_terms_count" -> knownTerms.size,
          "query_count" -> queries.size,
          "elasticsearch_requests" -> requests,
          "avoided_requests" -> avoided,
          "true_positives" -> tp,
          "true_negatives" -> tn,
          "false_positives" -> fp,
          "false_negatives" -> fn,
          "observed_false_positive_rate" -> fpr,
          "false_negative_rate" -> fnr,
          "incorrect_exact_results" -> incorrect,
          "memory_bytes" -> memory,
          "build_time_ms" -> buildMs,
          "lookup_time_ms" -> elapsed,
          "total_time_ms" -> (elapsed + buildMs),
          "average_latency_ms" ->
            (elapsed / queries.size),
          "throughput_per_second" ->
            (queries.size * 1000.0 / elapsed),
          "request_reduction_rate" ->
            (avoided.toDouble / queries.size)
        )

        output += result

        println("\n=== BENCHMARK RESULT ===")

        result.toSeq.sortBy(_._1).foreach {
          case (key, value) =>
            println(s"$key: $value")
        }

        require(fn == 0, s"False negatives for $strategy")

        require(
          incorrect == 0,
          s"Incorrect exact results for $strategy"
        )
      }
    }

    val file = new File(
      "results/evaluation/real-workload-v5-benchmark.json"
    )

    mapper.writerWithDefaultPrettyPrinter()
      .writeValue(file, output.result())

    println("\nBenchmark completed successfully.")
    println(s"Results saved: ${file.getPath}")
  }
}
