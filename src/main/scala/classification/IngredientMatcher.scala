package classification

final class IngredientMatcher(
    val bloomFilter: BloomFilterManager,
    exactLookup: String => Option[IngredientRecord]
) {

  def matchIngredient(
      ingredient: String
  ): IngredientMatch = {

    val candidates =
      IngredientNormalizer.candidates(ingredient)

    val normalized =
      candidates.headOption.getOrElse("")

    val positiveCandidates =
      candidates.filter(bloomFilter.mightContain)

    val lookupResults =
      positiveCandidates.map(exactLookup)

    val records = lookupResults
      .flatten
      .distinctBy(_.ingredient_id)

    val ambiguous = records.size > 1

    val matched =
      if (ambiguous) None
      else records.headOption

    IngredientMatch(
      input_term = ingredient,
      normalized_term = normalized,
      bloom_positive = positiveCandidates.nonEmpty,
      exact_lookup_performed = positiveCandidates.nonEmpty,
      matched_ingredient = matched,
      candidate_count = candidates.size,
      exact_lookup_requests = positiveCandidates.size,
      ambiguous = ambiguous,
      false_positive_count = lookupResults.count(_.isEmpty)
    )
  }

  def matchIngredients(
      ingredients: Seq[String]
  ): Seq[IngredientMatch] = {

    ingredients.map(matchIngredient)
  }
}
