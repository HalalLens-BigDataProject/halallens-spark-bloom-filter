package classification

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import com.typesafe.config.ConfigFactory

import org.apache.spark.util.SizeEstimator

import scala.jdk.CollectionConverters._
import scala.util.Random

object BloomFilterBenchmark {

  private var blackhole: Long = 0L

  private case class Timing(
      milliseconds: Double,
      positiveResults: Int
  )

  private def measureLookup(
      queries: Array[String],
      lookup: String => Boolean
  ): Timing = {

    var positiveResults = 0

    val start = System.nanoTime()

    var i = 0

    while (i < queries.length) {

      if (lookup(queries(i))) {
        positiveResults += 1
      }

      i += 1
    }

    val elapsedMs =
      (System.nanoTime() - start) / 1000000.0

    blackhole += positiveResults

    Timing(
      elapsedMs,
      positiveResults
    )
  }

  private def memoryBytes(
      value: AnyRef
  ): Long = {

    SizeEstimator.estimate(value)
  }

  def main(args: Array[String]): Unit = {

    val config = ConfigFactory
      .parseFile(new File("config/application.conf"))
      .resolve()
      .getConfig("halallens.benchmark")

    val datasetSizes =
      config.getIntList("dataset-sizes")
        .asScala.map(_.intValue()).toVector

    val probabilities =
      config.getDoubleList(
        "false-positive-probabilities"
      ).asScala.map(_.doubleValue()).toVector

    val randomSeed =
      config.getLong("random-seed")

    val repetitions =
      config.getInt("repetitions")

    val outputDirectory = Paths.get(
      config.getString("output-directory")
    )

    Files.createDirectories(outputDirectory)

    val outputFile =
      outputDirectory.resolve(
        "bloom-filter-benchmark.csv"
      )

    val writer = Files.newBufferedWriter(
      outputFile,
      StandardCharsets.UTF_8
    )

    val header = Seq(
      "dataset_size",
      "target_fpr",
      "repetition",
      "bit_size",
      "hash_functions",
      "query_count",
      "positive_queries",
      "negative_queries",
      "bloom_build_ms",
      "hashset_build_ms",
      "bloom_lookup_ms",
      "hashset_lookup_ms",
      "bloom_bit_memory_bytes",
      "bloom_allocated_bit_bytes",
      "bloom_estimated_memory_bytes",
      "hashset_estimated_memory_bytes",
      "true_positives",
      "true_negatives",
      "false_positives",
      "false_negatives",
      "hashset_false_positives",
      "hashset_false_negatives",
      "actual_fpr",
      "actual_fnr",
      "estimated_fpr",
      "theoretical_fpr",
      "bloom_accuracy",
      "hashset_accuracy",
      "memory_reduction_percent"
    )

    try {

      writer.write(header.mkString(","))
      writer.newLine()

      println(
        "\nHalalLens Bloom Filter Benchmark"
      )

      val warmupTerms = Vector.tabulate(
        10000
      )(i => s"warmup_$i")

      val warmupBloom =
        new BloomFilterManager(10000, 0.01)

      val warmupExact =
        new HashSetComparator()

      warmupBloom.addAll(warmupTerms)
      warmupExact.addAll(warmupTerms)

      val warmupQueries = (
        warmupTerms ++
          Vector.tabulate(10000)(
            i => s"warmup_absent_$i"
          )
      ).toArray

      for (_ <- 1 to 5) {

        measureLookup(
          warmupQueries,
          warmupBloom.mightContain
        )

        measureLookup(
          warmupQueries,
          warmupExact.contains
        )
      }

      for {

        datasetSize <- datasetSizes

      } {

        require(
          datasetSize > 0,
          "Dataset size must be positive."
        )

        val insertedTerms =
          Vector.tabulate(datasetSize)(
            i => s"ingredient_$i"
          )

        val querySize =
          math.min(datasetSize, 100000)

        val random =
          new Random(randomSeed + datasetSize)

        val positiveQueries =
          Vector.fill(querySize) {

            insertedTerms(
              random.nextInt(datasetSize)
            )
          }

        val negativeQueries =
          Vector.tabulate(querySize)(
            i => s"absent_ingredient_$i"
          )

        val mixedQueries = random.shuffle(
          positiveQueries ++ negativeQueries
        ).toArray

        for {

          probability <- probabilities

          repetition <- 1 to repetitions

        } {

          println(
            s"\nSize=$datasetSize, " +
            s"FPR=$probability, " +
            s"Run=$repetition/$repetitions"
          )

          val bloomStart =
            System.nanoTime()

          val bloom =
            new BloomFilterManager(
              datasetSize,
              probability
            )

          bloom.addAll(insertedTerms)

          val bloomBuildMs =
            (System.nanoTime() - bloomStart) /
              1000000.0

          val exactStart =
            System.nanoTime()

          val exact =
            new HashSetComparator()

          exact.addAll(insertedTerms)

          val exactBuildMs =
            (System.nanoTime() - exactStart) /
              1000000.0

          measureLookup(
            mixedQueries,
            bloom.mightContain
          )

          measureLookup(
            mixedQueries,
            exact.contains
          )

          val (bloomTiming, exactTiming) =

            if (repetition % 2 == 1) {

              val b = measureLookup(
                mixedQueries,
                bloom.mightContain
              )

              val e = measureLookup(
                mixedQueries,
                exact.contains
              )

              (b, e)

            } else {

              val e = measureLookup(
                mixedQueries,
                exact.contains
              )

              val b = measureLookup(
                mixedQueries,
                bloom.mightContain
              )

              (b, e)
            }

          val truePositives =
            positiveQueries.count(
              bloom.mightContain
            )

          val falseNegatives =
            positiveQueries.size -
              truePositives

          val falsePositives =
            negativeQueries.count(
              bloom.mightContain
            )

          val trueNegatives =
            negativeQueries.size -
              falsePositives

          val exactFalsePositives =
            negativeQueries.count(
              exact.contains
            )

          val exactFalseNegatives =
            positiveQueries.count(
              term => !exact.contains(term)
            )

          val actualFpr =
            falsePositives.toDouble /
              negativeQueries.size

          val actualFnr =
            falseNegatives.toDouble /
              positiveQueries.size

          val bloomAccuracy =
            (truePositives + trueNegatives)
              .toDouble / mixedQueries.length

          val exactAccuracy =
            1.0 -
              (
                exactFalsePositives +
                  exactFalseNegatives
              ).toDouble / mixedQueries.length

          val bloomMemory =
            memoryBytes(bloom)

          val exactMemory =
            memoryBytes(exact)

          val memoryReduction =
            (
              1.0 -
                bloomMemory.toDouble /
                  exactMemory
            ) * 100.0

          val row = Seq[Any](
            datasetSize,
            probability,
            repetition,
            bloom.bitSize,
            bloom.numberOfHashFunctions,
            mixedQueries.length,
            positiveQueries.size,
            negativeQueries.size,
            bloomBuildMs,
            exactBuildMs,
            bloomTiming.milliseconds,
            exactTiming.milliseconds,
            bloom.theoreticalMemoryBytes,
            bloom.allocatedBitStorageBytes,
            bloomMemory,
            exactMemory,
            truePositives,
            trueNegatives,
            falsePositives,
            falseNegatives,
            exactFalsePositives,
            exactFalseNegatives,
            actualFpr,
            actualFnr,
            bloom.estimatedFalsePositiveRate,
            bloom.theoreticalFalsePositiveRate(
              datasetSize
            ),
            bloomAccuracy,
            exactAccuracy,
            memoryReduction
          )

          writer.write(
            row.mkString(",")
          )

          writer.newLine()
          writer.flush()

          println(
            f"Bloom lookup: " +
            f"${bloomTiming.milliseconds}%.4f ms"
          )

          println(
            f"HashSet lookup: " +
            f"${exactTiming.milliseconds}%.4f ms"
          )

          println(
            s"Bloom memory: $bloomMemory bytes"
          )

          println(
            s"HashSet memory: $exactMemory bytes"
          )

          println(
            f"Actual FPR: ${actualFpr * 100}%.4f%%"
          )

          println(
            s"False negatives: $falseNegatives"
          )

          println(
            f"Memory reduction: $memoryReduction%.4f%%"
          )

          require(
            falseNegatives == 0,
            "Bloom Filter produced false negatives."
          )

          require(
            exactFalsePositives == 0 &&
            exactFalseNegatives == 0,
            "HashSet membership validation failed."
          )
        }
      }

      println(
        "\nBenchmark completed successfully."
      )

      println(
        s"Results saved to: " +
        s"${outputFile.toAbsolutePath}"
      )

      println(
        s"Lookup checksum: $blackhole"
      )

    } finally {

      writer.close()
    }
  }
}