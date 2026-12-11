package classification

import java.time.Instant

final class ProductClassifier(
    val matcher: IngredientMatcher,
    val knowledgeBaseVersion: String,
    val allowTestClassifications: Boolean = false
) {

  import ClassificationStatus._

  private def cleanTerms(
      values: Seq[String]
  ): Seq[String] = {

    Option(values)
      .getOrElse(Seq.empty[String])
      .map(IngredientNormalizer.normalize)
      .filter(_.nonEmpty)
      .distinct
  }

  private def requiresAttention(
      record: IngredientRecord
  ): Boolean = {

    record.classification != HALAL ||
    record.requires_verification
  }

  def classify(
      product: ProductInput
  ): ProductResult = {

    val startTime = System.nanoTime()

    val ingredients =
      cleanTerms(product.ingredients)

    val additives =
      cleanTerms(product.additives)

    val allTerms =
      (ingredients ++ additives).distinct

    val matches =
      matcher.matchIngredients(allTerms)

    val matchedRecords = matches
      .flatMap(_.matched_ingredient)
      .distinctBy(_.ingredient_id)

    val unresolvedMatches = matches
      .filter(_.matched_ingredient.isEmpty)

    val unknownIngredients = unresolvedMatches
      .map(_.input_term)
      .distinct

    val halalIngredients = matchedRecords
      .filter(record =>
        record.classification == HALAL &&
        !record.requires_verification
      )
      .map(_.ingredient_name)
      .distinct

    val haramIngredients = matchedRecords
      .filter(_.classification == HARAM)
      .map(_.ingredient_name)
      .distinct

    val suspectIngredients = matchedRecords
      .filter(_.classification == MUSHBOOH)
      .map(_.ingredient_name)
      .distinct

    val verificationIngredients = matchedRecords
      .filter { record =>
        !Set(HARAM, MUSHBOOH).contains(record.classification) &&
        (
          record.classification != HALAL ||
          record.requires_verification
        )
      }
      .map(_.ingredient_name)
      .distinct

    val flaggedRecords = matchedRecords
      .filter(requiresAttention)

    val flaggedIngredients =
      flaggedRecords.map { record =>

        FlaggedIngredient(
          ingredient_id = record.ingredient_id,
          name = record.ingredient_name,
          classification = record.classification,
          origin = record.origin,
          reason = record.reason,
          is_verified = record.is_verified,
          evidence = record.evidence,
          requires_verification =
            record.requires_verification
        )
      }

    val containsHaram = matchedRecords.exists(
      _.classification == HARAM
    )

    val containsMushbooh = matchedRecords.exists(
      _.classification == MUSHBOOH
    )

    val needsVerification =
      ingredients.isEmpty ||
      unresolvedMatches.nonEmpty ||
      matchedRecords.exists { record =>
        record.requires_verification ||
        !Set(HALAL, HARAM, MUSHBOOH)
          .contains(record.classification)
      }

    val status =
      if (containsHaram) HARAM
      else if (containsMushbooh) MUSHBOOH
      else if (needsVerification) NEEDS_VERIFICATION
      else HALAL

    val reasons = Vector.newBuilder[String]

    reasons +=
      "Reference-based ingredient analysis, not halal certification."

    flaggedRecords.foreach { record =>

      reasons +=
        s"${record.ingredient_name}: ${record.reason}"
    }

    unresolvedMatches.foreach { result =>

      if (result.ambiguous) {
        reasons +=
          s"Ambiguous ingredient: ${result.input_term}"
      } else {
        reasons +=
          s"Unknown ingredient: ${result.input_term}"
      }
    }

    if (ingredients.isEmpty) {

      reasons +=
        "Product ingredient information is missing."
    }

    if (matchedRecords.exists(record => !record.is_verified)) {

      reasons +=
        "Some reference records are not independently verified."
    }

    if (status == HALAL) {

      reasons +=
        "All available ingredient terms satisfy the reference-based rules."
    }

    val candidateChecks =
      matches.map(_.candidate_count).sum

    val exactLookups =
      matches.map(_.exact_lookup_requests).sum

    val bloomHits = exactLookups

    val bloomMisses =
      candidateChecks - bloomHits

    val falsePositives =
      matches.map(_.false_positive_count).sum

    val processingTime =
      (System.nanoTime() - startTime) / 1000000.0

    ProductResult(
      request_id = product.request_id,
      product_id = product.product_id,
      barcode = product.barcode,
      product_name = product.product_name,
      brand = product.brand,
      ingredients_text = product.ingredients_text,
      ingredients = ingredients,
      additives = additives,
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
      processing_time_ms = processingTime,
      is_test_data = product.is_test_data,
      knowledge_base_version = knowledgeBaseVersion,
      created_at = product.created_at,
      analyzed_at = Instant.now().toString,
      countries_tags = product.countries_tags,
      event_time = Option(product.event_time)
        .getOrElse(product.created_at),
      classification_version = "5.0",
      flagged_ingredient_names =
        flaggedIngredients.map(_.name).distinct,
      unknown_ingredient_count =
        unresolvedMatches.size,
      matched_ingredient_count =
        matches.count(_.matched_ingredient.nonEmpty),
      bloom_false_positives = falsePositives,
      avoided_lookup_count = bloomMisses,
      ingredients_halal = halalIngredients,
      ingredients_haram = haramIngredients,
      ingredients_suspect = suspectIngredients,
      ingredients_needs_verification = verificationIngredients,
      requires_verification =
        needsVerification ||
        status == MUSHBOOH ||
        matchedRecords.exists(record => !record.is_verified)
    )
  }

  def classifyAll(
      products: Seq[ProductInput]
  ): Seq[ProductResult] = {

    products.map(classify)
  }
}
