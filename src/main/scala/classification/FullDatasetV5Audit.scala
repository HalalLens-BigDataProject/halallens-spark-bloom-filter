package classification

import java.io.File
import java.nio.file.{Files, Paths}
import java.time.Instant

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.typesafe.config.ConfigFactory

import org.apache.spark.util.SizeEstimator

object FullDatasetV5Audit {

  private val mapper = new ObjectMapper()
    .registerModule(DefaultScalaModule)

  private val errors =
    mutable.Map.empty[String, Long].withDefaultValue(0L)

  private val examples =
    mutable.ArrayBuffer.empty[Map[String, String]]

  private case class Reference(
      id: String,
      name: String,
      status: String,
      requiresVerification: Boolean
  )

  private class Metrics {

    var tp = 0L
    var tn = 0L
    var fp = 0L
    var fn = 0L

    def add(expected: Boolean, actual: Boolean): Unit = {
      if (expected && actual) tp += 1
      else if (!expected && !actual) tn += 1
      else if (!expected && actual) fp += 1
      else fn += 1
    }

    def total: Long = tp + tn + fp + fn

    def percentage(a: Long, b: Long): Double =
      if (b == 0) 0.0
      else a.toDouble / b * 100.0

    def summary: Map[String, Any] = Map(
      "queries" -> total,
      "true_positives" -> tp,
      "true_negatives" -> tn,
      "false_positives" -> fp,
      "false_negatives" -> fn,
      "false_positive_rate_percent" ->
        percentage(fp, fp + tn),
      "false_negative_rate_percent" ->
        percentage(fn, fn + tp),
      "exact_requests" -> (tp + fp),
      "avoided_requests" -> (tn + fn),
      "request_reduction_percent" ->
        percentage(tn + fn, total)
    )
  }

  private def strings(node: JsonNode): Vector[String] =
    node.elements().asScala.map(_.asText()).toVector

  private def check(
      condition: Boolean,
      error: String,
      barcode: String
  ): Unit = {

    if (!condition) {
      errors(error) += 1

      if (examples.size < 100) {
        examples += Map(
          "barcode" -> barcode,
          "error" -> error
        )
      }
    }
  }

  private def search(
      client: ElasticsearchClient,
      endpoint: String,
      body: Map[String, Any]
  ): JsonNode = {

    val response = client.request(
      "POST",
      endpoint,
      Some(mapper.writeValueAsString(body))
    )

    require(
      !response.path("timed_out").asBoolean(true),
      "Elasticsearch search timed out."
    )

    require(
      response.path("_shards").path("failed").asInt(-1) == 0,
      "Elasticsearch shard failure."
    )

    response
  }

  private def clean(values: Vector[String]): Vector[String] =
    values
      .map(IngredientNormalizer.normalize)
      .filter(_.nonEmpty)
      .distinct

  def main(args: Array[String]): Unit = {

    val startTime = System.nanoTime()

    val config = ConfigFactory
      .parseFile(new File("config/application.conf"))
      .resolve()
      .getConfig("halallens")

    val client = new ElasticsearchClient(
      baseUrl = config.getString("elasticsearch.url"),
      knowledgeBaseIndex =
        config.getString("elasticsearch.knowledge-base-index"),
      productsIndex =
        config.getString("elasticsearch.products-index"),
      timeoutSeconds =
        config.getInt("elasticsearch.timeout-seconds")
    )

    val expectedVersion =
      config.getString("elasticsearch.knowledge-base-version")

    val integrityPath = Paths.get(
      "../halallens-elasticsearch/results/evaluation/" +
        "v5-release-integrity.json"
    )

    require(
      Files.exists(integrityPath),
      "Run release integrity validation first."
    )

    val integrity = mapper.readTree(integrityPath.toFile)

    require(integrity.path("validation_passed").asBoolean())
    require(
      integrity.path("knowledge_base_version").asText() ==
        expectedVersion
    )

    val server = client.request("GET", "/")
    val serverVersion = server.path("version").path("number").asText()

    require(serverVersion.startsWith("9."))
    require(
      server.path("cluster_uuid").asText() ==
        integrity.path("elasticsearch_cluster_uuid").asText()
    )

    val kbResponse = search(
      client,
      "/" + client.knowledgeBaseIndex + "/_search",
      Map(
        "size" -> 10000,
        "track_total_hits" -> true,
        "query" -> Map("match_all" -> Map.empty[String, Any])
      )
    )

    val kbHits = kbResponse.path("hits").path("hits")
      .elements().asScala.toVector

    require(kbHits.size == 3595)
    require(
      kbResponse.path("hits").path("total")
        .path("value").asLong() == kbHits.size
    )

    val reference =
      mutable.Map.empty[String, Reference]

    val referenceIds = mutable.HashSet.empty[String]

    kbHits.foreach { hit =>

      val source = hit.path("_source")

      val record = Reference(
        source.path("ingredient_id").asText(),
        source.path("ingredient_name").asText(),
        source.path("classification").asText(),
        source.path("requires_verification").asBoolean(true)
      )

      require(referenceIds.add(record.id), "Duplicate reference ID.")

      val terms =
        Vector(record.name) ++
          strings(source.path("aliases")) ++
          strings(source.path("e_numbers"))

      terms.map(BloomFilterManager.normalize)
        .filter(_.nonEmpty)
        .distinct
        .foreach { term =>

          require(
            !reference.contains(term) ||
              reference(term).id == record.id,
            "Conflicting exact term: " + term
          )

          reference(term) = record
        }
    }

    val knownTerms = reference.keys.toVector.sorted

    require(knownTerms.size == 6185)

    val loaderTerms = KnowledgeBaseLoader.loadTerms(client)

    require(
      loaderTerms == knownTerms,
      "Reference vocabulary differs from production loader."
    )

    val probability =
      config.getDouble("bloom-filter.false-positive-probability")

    val bloom = new BloomFilterManager(
      knownTerms.size,
      probability
    )

    bloom.addAll(knownTerms)

    val hashSet = new HashSetComparator()
    hashSet.addAll(knownTerms)

    require(knownTerms.forall(bloom.mightContain))
    require(knownTerms.forall(hashSet.contains))

    val bloomMemory = SizeEstimator.estimate(bloom)
    val hashSetMemory = SizeEstimator.estimate(hashSet)

    val occurrenceMetrics = new Metrics()
    val uniqueMetrics = new Metrics()

    val uniqueCandidates = mutable.HashSet.empty[String]
    val uniqueBarcodes = mutable.HashSet.empty[String]

    val expectedStatuses =
      mutable.Map.empty[String, Long].withDefaultValue(0L)

    val actualStatuses =
      mutable.Map.empty[String, Long].withDefaultValue(0L)

    val falsePositiveTerms =
      mutable.Map.empty[String, Long].withDefaultValue(0L)

    var processed = 0L
    var ingredientOccurrences = 0L
    var matchedOccurrences = 0L
    var unknownOccurrences = 0L
    var hashSetDisagreements = 0L

    val expectedCount = client.count(client.productsIndex)

    require(expectedCount == 100000)

    var page = search(
      client,
      "/" + client.productsIndex + "/_search?scroll=5m",
      Map(
        "size" -> 500,
        "sort" -> Seq("_doc"),
        "track_total_hits" -> true,
        "_source" -> Seq(
          "barcode",
          "ingredients",
          "additives",
          "halal_status",
          "ingredients_halal",
          "ingredients_haram",
          "ingredients_suspect",
          "ingredients_needs_verification",
          "unknown_ingredients",
          "ingredient_count",
          "matched_ingredient_count",
          "unknown_ingredient_count",
          "exact_lookup_count",
          "avoided_lookup_count",
          "bloom_filter_hits",
          "bloom_filter_misses",
          "bloom_false_positives",
          "knowledge_base_version",
          "classification_version",
          "is_test_data"
        ),
        "query" -> Map(
          "match_all" -> Map.empty[String, Any]
        )
      )
    )

    var scrollId = page.path("_scroll_id").asText()

    try {

      while (page.path("hits").path("hits").size() > 0) {

        page.path("hits").path("hits")
          .elements().asScala.foreach { hit =>

            val product = hit.path("_source")

            val barcode = product.path("barcode").asText()

            check(
              barcode.nonEmpty && uniqueBarcodes.add(barcode),
              "invalid_or_duplicate_barcode",
              barcode
            )

            check(
              product.path("knowledge_base_version").asText() ==
                expectedVersion,
              "knowledge_base_version",
              barcode
            )

            check(
              product.path("classification_version").asText() == "5.0",
              "classification_version",
              barcode
            )

            check(
              product.path("is_test_data").isBoolean &&
                !product.path("is_test_data").asBoolean(),
              "unexpected_test_data",
              barcode
            )

            val ingredients = clean(
              strings(product.path("ingredients"))
            )

            val additives = clean(
              strings(product.path("additives"))
            )

            val allTerms = (ingredients ++ additives).distinct

            val matched = mutable.ArrayBuffer.empty[Reference]
            val unresolved = mutable.ArrayBuffer.empty[String]

            val localMetrics = new Metrics()

            allTerms.foreach { term =>

              val candidates =
                IngredientNormalizer.candidates(term)

              candidates.foreach { candidate =>

                val exactPositive = reference.contains(candidate)
                val bloomPositive = bloom.mightContain(candidate)

                val hashSetPositive = hashSet.contains(candidate)

                if (hashSetPositive != exactPositive) {
                  hashSetDisagreements += 1
                }

                occurrenceMetrics.add(exactPositive, bloomPositive)
                localMetrics.add(exactPositive, bloomPositive)

                if (uniqueCandidates.add(candidate)) {
                  uniqueMetrics.add(exactPositive, bloomPositive)
                }

                if (!exactPositive && bloomPositive) {
                  falsePositiveTerms(candidate) += 1
                }
              }

              val records = candidates
                .flatMap(reference.get)
                .distinctBy(_.id)

              if (records.size == 1) {
                matched += records.head
                matchedOccurrences += 1
              } else {
                unresolved += term
                unknownOccurrences += 1
              }
            }

            val records = matched.toVector.distinctBy(_.id)

            val halal = records.filter(r =>
              r.status == "HALAL" &&
                !r.requiresVerification
            ).map(_.name).toSet

            val haram = records.filter(
              _.status == "HARAM"
            ).map(_.name).toSet

            val suspect = records.filter(
              _.status == "MUSHBOOH"
            ).map(_.name).toSet

            val verification = records.filter { r =>
              r.status != "HARAM" &&
              r.status != "MUSHBOOH" &&
              (r.status != "HALAL" || r.requiresVerification)
            }.map(_.name).toSet

            val expectedStatus =
              if (haram.nonEmpty) "HARAM"
              else if (suspect.nonEmpty) "MUSHBOOH"
              else if (
                ingredients.isEmpty ||
                unresolved.nonEmpty ||
                verification.nonEmpty
              ) "NEEDS_VERIFICATION"
              else "HALAL"

            val actualStatus =
              product.path("halal_status").asText()

            expectedStatuses(expectedStatus) += 1
            actualStatuses(actualStatus) += 1

            check(
              expectedStatus == actualStatus,
              "product_status_mismatch",
              barcode
            )

            val categories = Map(
              "ingredients_halal" -> halal,
              "ingredients_haram" -> haram,
              "ingredients_suspect" -> suspect,
              "ingredients_needs_verification" -> verification,
              "unknown_ingredients" -> unresolved.toSet
            )

            categories.foreach { case (field, expected) =>
              check(
                product.path(field).isArray &&
                  strings(product.path(field)).toSet == expected,
                field + "_mismatch",
                barcode
              )
            }

            val storedMetrics = Map(
              "ingredient_count" -> allTerms.size.toLong,
              "matched_ingredient_count" -> matched.size.toLong,
              "unknown_ingredient_count" -> unresolved.size.toLong,
              "exact_lookup_count" -> (localMetrics.tp + localMetrics.fp),
              "avoided_lookup_count" -> (localMetrics.tn + localMetrics.fn),
              "bloom_filter_hits" -> (localMetrics.tp + localMetrics.fp),
              "bloom_filter_misses" -> (localMetrics.tn + localMetrics.fn),
              "bloom_false_positives" -> localMetrics.fp
            )

            storedMetrics.foreach { case (field, expected) =>
              check(
                product.path(field).asLong(-1L) == expected,
                field + "_mismatch",
                barcode
              )
            }

            ingredientOccurrences += allTerms.size
            processed += 1

            if (processed % 10000 == 0) {
              println(s"Audited: $processed / $expectedCount")
            }
        }

        page = search(
          client,
          "/_search/scroll",
          Map(
            "scroll" -> "5m",
            "scroll_id" -> scrollId
          )
        )

        scrollId = page.path("_scroll_id").asText(scrollId)
      }

    } finally {

      if (scrollId.nonEmpty) {
        client.request(
          "DELETE",
          "/_search/scroll",
          Some(mapper.writeValueAsString(
            Map("scroll_id" -> Seq(scrollId))
          ))
        )
      }
    }

    val passed =
      processed == expectedCount &&
      uniqueBarcodes.size.toLong == expectedCount &&
      occurrenceMetrics.fn == 0 &&
      uniqueMetrics.fn == 0 &&
      hashSetDisagreements == 0 &&
      errors.isEmpty

    val summary = Map[String, Any](
      "validation_passed" -> passed,
      "evaluated_at" -> Instant.now().toString,
      "elasticsearch_version" -> serverVersion,
      "knowledge_base_version" -> expectedVersion,
      "knowledge_base_records" -> kbHits.size,
      "known_terms" -> knownTerms.size,
      "products_audited" -> processed,
      "unique_barcodes" -> uniqueBarcodes.size,
      "ingredient_occurrences" -> ingredientOccurrences,
      "matched_occurrences" -> matchedOccurrences,
      "unknown_occurrences" -> unknownOccurrences,
      "expected_classification" -> expectedStatuses.toMap,
      "stored_classification" -> actualStatuses.toMap,
      "classification_mismatches" ->
        errors("product_status_mismatch"),
      "hashset_membership_disagreements" -> hashSetDisagreements,
      "candidate_occurrence_metrics" -> occurrenceMetrics.summary,
      "unique_candidate_metrics" -> uniqueMetrics.summary,
      "target_fpr" -> probability,
      "memory" -> Map(
        "bit_size" -> bloom.bitSize,
        "hash_functions" -> bloom.numberOfHashFunctions,
        "theoretical_bytes" -> bloom.theoreticalMemoryBytes,
        "allocated_bit_storage_bytes" -> bloom.allocatedBitStorageBytes,
        "bloom_estimated_object_bytes" -> bloomMemory,
        "hashset_estimated_object_bytes" -> hashSetMemory,
        "memory_reduction_percent" ->
          ((1.0 - bloomMemory.toDouble / hashSetMemory) * 100.0)
      ),
      "top_false_positive_terms" ->
        falsePositiveTerms.toVector.sortBy(x => -x._2)
          .take(20).map { case (term, count) =>
            Map("term" -> term, "occurrences" -> count)
          },
      "errors" -> errors.toMap,
      "error_examples" -> examples.toVector,
      "audit_elapsed_ms" ->
        ((System.nanoTime() - startTime) / 1000000.0),
      "notes" -> Seq(
        "Exact membership uses an in-memory reference from the live knowledge base.",
        "Production normalization is reused to reproduce candidate generation.",
        "Agreement measures implementation consistency, not religious certification.",
        "Audit elapsed time is not Elasticsearch-only lookup latency.",
        "No product documents or Kafka events were modified."
      )
    )

    val output = Paths.get("results/evaluation")
    Files.createDirectories(output)

    val report = output.resolve("v5-full-dataset-exact-audit.json")

    mapper.writerWithDefaultPrettyPrinter()
      .writeValue(report.toFile, summary)

    println(
      mapper.writerWithDefaultPrettyPrinter()
        .writeValueAsString(summary)
    )

    println("Report: " + report)

    require(passed, "FULL DATASET EXACT AUDIT FAILED.")

    println("FULL DATASET EXACT AUDIT PASSED.")
  }
}