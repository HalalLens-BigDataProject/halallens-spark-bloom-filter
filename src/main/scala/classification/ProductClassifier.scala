package classification

import java.time.Instant

final class ProductClassifier(
    val matcher: IngredientMatcher,
    val knowledgeBaseVersion: String,
    val allowTestClassifications: Boolean = false
) {

  import ClassificationStatus._

  private def requiresAttention(
      ingredient: IngredientRecord,
      testMode: Boolean
  ): Boolean = {

    ingredient.classification != HALAL ||
    ingredient.requires_verification ||
    (!testMode && !ingredient.is_verified)
  }

  def classify(
      product: ProductInput
  ): ProductResult = {

    val startTime = System.nanoTime()

    val testMode =
      allowTestClassifications &&
        product.is_test_data

    val normalizedIngredients =
      product.ingredients
        .map(BloomFilterManager.normalize)
        .filter(_.nonEmpty)
        .distinct

    val normalizedAdditives =
      product.additives
        .map(BloomFilterManager.normalize)
        .filter(_.nonEmpty)
        .distinct

    val allTerms = (
      normalizedIngredients ++
        normalizedAdditives
    ).distinct

    val missingIngredientList =
      normalizedIngredients.isEmpty

    val matches =
      matcher.matchIngredients(allTerms)

    val matchedRecords = matches
      .flatMap(_.matched_ingredient)
      .distinctBy(_.ingredient_id)

    val unknownIngredients = matches
      .filter(_.matched_ingredient.isEmpty)
      .map(_.normalized_term)
      .distinct

    val flaggedRecords = matchedRecords
      .filter(record =>
        requiresAttention(record, testMode)
      )

    val flaggedIngredients =
      flaggedRecords.map { record =>

        FlaggedIngredient(
          ingredient_id = record.ingredient_id,
          name = record.ingredient_name,
          classification = record.classification,
          origin = record.origin,
          reason = record.reason,
          is_verified = record.is_verified,
          evidence = record.evidence
        )
      }

    val containsHaram =
      matchedRecords.exists { record =>

        record.classification == HARAM &&
        (testMode || record.is_verified)
      }

    val status =

      if (containsHaram) {

        HARAM

      } else if (
        missingIngredientList ||
        unknownIngredients.nonEmpty ||
        flaggedIngredients.nonEmpty
      ) {

        MUSHBOOH

      } else {

        HALAL
      }

    val reasons =
      Vector.newBuilder[String]

    if (testMode) {

      reasons +=
        "Simulated classification for development testing only."
    }

    flaggedRecords.foreach { record =>

      reasons +=
        s"${record.ingredient_name}: ${record.reason}"

      if (!record.is_verified) {

        reasons +=
          s"${record.ingredient_name}: Evidence not verified."
      }
    }

    unknownIngredients.foreach { ingredient =>

      reasons +=
        s"Unknown ingredient: $ingredient"
    }

    if (missingIngredientList) {

      reasons +=
        "Product ingredient information is missing."
    }

    if (status == HALAL) {

      reasons +=
        "All available ingredient terms satisfy the applicable classification rules."
    }

    val bloomHits = matches.count(
      _.bloom_positive
    )

    val bloomMisses = matches.count(
      result => !result.bloom_positive
    )

    val exactLookups = matches.count(
      _.exact_lookup_performed
    )

    val processingTimeMs =
      (System.nanoTime() - startTime) / 1000000.0

    ProductResult(

      request_id = product.request_id,

      product_id = product.product_id,

      barcode = product.barcode,

      product_name = product.product_name,

      brand = product.brand,

      ingredients_text = product.ingredients_text,

      ingredients = normalizedIngredients,

      additives = normalizedAdditives,

      source = product.source,

      halal_status = status,

      flagged_ingredients = flaggedIngredients,

      unknown_ingredients = unknownIngredients,

      reasons = reasons.result().distinct,

      ingredient_count = allTerms.size,

      flagged_count = flaggedIngredients.size,

      bloom_filter_hits = bloomHits,

      bloom_filter_misses = bloomMisses,

      exact_lookup_count = exactLookups,

      processing_time_ms = processingTimeMs,

      is_test_data = product.is_test_data,

      knowledge_base_version =
        knowledgeBaseVersion,

      created_at = product.created_at,

      analyzed_at = Instant.now().toString
    )
  }

  def classifyAll(
      products: Seq[ProductInput]
  ): Seq[ProductResult] = {

    products.map(classify)
  }
}