package classification

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import com.typesafe.config.ConfigFactory
import com.fasterxml.jackson.core.`type`.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule

import org.apache.spark.util.SizeEstimator

object ElasticsearchBenchmark {

  case class BenchmarkResult(
      approach: String,
      repetition: Int,
      totalChecks: Int,
      exactLookups: Int,
      avoidedLookups: Int,
      lookupReductionPercent: Double,
      elapsedMs: Double,
      averageLookupMs: Double,
      membershipMemoryBytes: Long,
      referenceMemoryBytes: Long,
      mismatches: Int
  )

  def main(args: Array[String]): Unit = {

    val config = ConfigFactory
      .parseFile(new File("config/application.conf"))
      .resolve()
      .getConfig("halallens")

    val mapper = new ObjectMapper()
      .registerModule(DefaultScalaModule)

    val reference = mapper.readValue(
      new File(
        config.getString("data.ingredient-reference-file")
      ),
      classOf[IngredientReference]
    )

    val products = mapper.readValue(
      new File(
        config.getString("data.products-file")
      ),
      new TypeReference[Vector[ProductInput]]() {}
    )

    require(
      products.forall(_.is_test_data),
      "Benchmark accepts development data only."
    )

    val client = new ElasticsearchClient(

      baseUrl = config.getString(
        "elasticsearch.url"
      ),

      knowledgeBaseIndex = config.getString(
        "elasticsearch.knowledge-base-index"
      ),

      productsIndex = config.getString(
        "elasticsearch.products-index"
      ),

      timeoutSeconds = config.getInt(
        "elasticsearch.timeout-seconds"
      )
    )

    require(
      client.ping(),
      "Elasticsearch connection failed."
    )

    val bloom = new BloomFilterManager(

      reference.flagged_terms.size,

      config.getDouble(
        "bloom-filter.false-positive-probability"
      )
    )

    bloom.addAll(reference.flagged_terms)

    val hashSet = new HashSetComparator()

    hashSet.addAll(reference.flagged_terms)

    val queries = products.flatMap { product =>

      (
        product.ingredients ++
        product.additives
      )
        .map(BloomFilterManager.normalize)
        .filter(_.nonEmpty)
        .distinct
    }

    require(
      queries.nonEmpty,
      "No ingredient queries available."
    )

    require(
      reference.flagged_terms.forall(
        bloom.mightContain
      ),
      "Bloom membership validation failed."
    )

    val expectedResults = queries.map(
      client.exactIngredientLookup
    )

    require(
      queries.zip(expectedResults).forall {
        case (term, expected) =>
          reference.known_terms.get(term) == expected
      },
      "Local reference does not match Elasticsearch."
    )

    val bloomMemory =
      SizeEstimator.estimate(bloom)

    val hashSetMemory =
      SizeEstimator.estimate(hashSet)

    val referenceMemory =
      SizeEstimator.estimate(reference.known_terms)

    val repetitions =
      config.getInt("benchmark.repetitions")

    def execute(
        approach: String,
        repetition: Int
    ): BenchmarkResult = {

      var exactLookups = 0

      val start = System.nanoTime()

      val actualResults = queries.map { term =>

        approach match {

          case "elasticsearch-only" =>

            exactLookups += 1

            client.exactIngredientLookup(term)

          case "bloom-elasticsearch" =>

            if (bloom.mightContain(term)) {

              exactLookups += 1

              client.exactIngredientLookup(term)

            } else {

              reference.known_terms.get(term)
            }

          case "hashset-elasticsearch" =>

            if (hashSet.contains(term)) {

              exactLookups += 1

              client.exactIngredientLookup(term)

            } else {

              reference.known_terms.get(term)
            }

          case _ =>

            throw new IllegalArgumentException(
              s"Unknown approach: $approach"
            )
        }
      }

      val elapsedMs =
        (System.nanoTime() - start) / 1000000.0

      val mismatches = actualResults
        .zip(expectedResults)
        .count {
          case (actual, expected) =>
            actual != expected
        }

      val avoidedLookups =
        queries.size - exactLookups

      val reduction =
        avoidedLookups.toDouble /
          queries.size * 100.0

      val membershipMemory = approach match {

        case "bloom-elasticsearch" =>
          bloomMemory

        case "hashset-elasticsearch" =>
          hashSetMemory

        case _ =>
          0L
      }

      val localReferenceMemory =

        if (approach == "elasticsearch-only") {

          0L

        } else {

          referenceMemory
        }

      BenchmarkResult(

        approach = approach,

        repetition = repetition,

        totalChecks = queries.size,

        exactLookups = exactLookups,

        avoidedLookups = avoidedLookups,

        lookupReductionPercent = reduction,

        elapsedMs = elapsedMs,

        averageLookupMs =
          elapsedMs / queries.size,

        membershipMemoryBytes =
          membershipMemory,

        referenceMemoryBytes =
          localReferenceMemory,

        mismatches = mismatches
      )
    }

    val approaches = Vector(
      "elasticsearch-only",
      "bloom-elasticsearch",
      "hashset-elasticsearch"
    )

    println(
      "\nHalalLens Elasticsearch Benchmark"
    )

    println(
      s"Products: ${products.size}"
    )

    println(
      s"Ingredient checks: ${queries.size}"
    )

    println(
      s"Repetitions: $repetitions"
    )

    println("\nRunning warm-up...")

    approaches.foreach { approach =>

      execute(approach, 0)
    }

    val results = Vector.newBuilder[BenchmarkResult]

    for (run <- 1 to repetitions) {

      val offset =
        (run - 1) % approaches.size

      val orderedApproaches =
        approaches.drop(offset) ++
          approaches.take(offset)

      orderedApproaches.foreach { approach =>

        val result =
          execute(approach, run)

        require(
          result.mismatches == 0,
          s"Result mismatch in $approach"
        )

        results += result

        println(
          s"\nApproach: ${result.approach}"
        )

        println(
          s"Repetition: ${result.repetition}"
        )

        println(
          s"Total checks: ${result.totalChecks}"
        )

        println(
          s"Exact lookups: ${result.exactLookups}"
        )

        println(
          s"Avoided lookups: ${result.avoidedLookups}"
        )

        println(
          f"Elapsed time: ${result.elapsedMs}%.4f ms"
        )

        println(
          f"Lookup reduction: ${result.lookupReductionPercent}%.2f%%"
        )

        println(
          s"Mismatches: ${result.mismatches}"
        )
      }
    }

    val allResults = results.result()

    val outputDirectory = Paths.get(
      config.getString(
        "benchmark.output-directory"
      )
    )

    Files.createDirectories(outputDirectory)

    val outputFile = outputDirectory.resolve(
      "elasticsearch-benchmark.csv"
    )

    val writer = Files.newBufferedWriter(
      outputFile,
      StandardCharsets.UTF_8
    )

    try {

      writer.write(

        "approach," +
        "repetition," +
        "total_checks," +
        "exact_lookups," +
        "avoided_lookups," +
        "lookup_reduction_percent," +
        "elapsed_ms," +
        "average_lookup_ms," +
        "membership_memory_bytes," +
        "reference_memory_bytes," +
        "mismatches"
      )

      writer.newLine()

      allResults.foreach { result =>

        val row = Seq[Any](
          result.approach,
          result.repetition,
          result.totalChecks,
          result.exactLookups,
          result.avoidedLookups,
          result.lookupReductionPercent,
          result.elapsedMs,
          result.averageLookupMs,
          result.membershipMemoryBytes,
          result.referenceMemoryBytes,
          result.mismatches
        )

        writer.write(row.mkString(","))

        writer.newLine()
      }

    } finally {

      writer.close()
    }

    println("\nBenchmark Summary")

    approaches.foreach { approach =>

      val runs = allResults.filter(
        _.approach == approach
      )

      val averageTime =
        runs.map(_.elapsedMs).sum /
          runs.size

      val averageLookups =
        runs.map(_.exactLookups).sum.toDouble /
          runs.size

      println(s"\n$approach")

      println(
        f"Average time: $averageTime%.4f ms"
      )

      println(
        f"Average exact lookups: $averageLookups%.2f"
      )

      println(
        s"Total mismatches: ${runs.map(_.mismatches).sum}"
      )
    }

    println(
      s"\nResults saved to: ${outputFile.toAbsolutePath}"
    )

    println(
      "Elasticsearch benchmark completed successfully."
    )
  }
}