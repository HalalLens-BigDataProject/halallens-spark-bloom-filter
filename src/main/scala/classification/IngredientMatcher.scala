package classification

final class IngredientMatcher(
    val bloomFilter: BloomFilterManager,
    val knownTerms: Map[String, IngredientRecord],
    exactLookup: String => Option[IngredientRecord]
) {

  def matchIngredient(
      ingredient: String
  ): IngredientMatch = {

    val normalized =
      BloomFilterManager.normalize(ingredient)

    if (normalized.isEmpty) {

      return IngredientMatch(
        input_term = ingredient,
        normalized_term = normalized,
        bloom_positive = false,
        exact_lookup_performed = false,
        matched_ingredient = None
      )
    }

    val bloomPositive =
      bloomFilter.mightContain(normalized)

    val referenceRecord =
      knownTerms.get(normalized)

    val matchedIngredient =

      if (bloomPositive) {

        val result = exactLookup(normalized)

        if (result != referenceRecord) {

          throw new IllegalStateException(
            s"Knowledge base version mismatch for: $normalized"
          )
        }

        result

      } else {

        referenceRecord
      }

    IngredientMatch(

      input_term = ingredient,

      normalized_term = normalized,

      bloom_positive = bloomPositive,

      exact_lookup_performed = bloomPositive,

      matched_ingredient = matchedIngredient
    )
  }

  def matchIngredients(
      ingredients: Seq[String]
  ): Seq[IngredientMatch] = {

    ingredients.map(matchIngredient)
  }
}