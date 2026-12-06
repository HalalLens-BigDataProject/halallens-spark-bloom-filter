package classification

import org.scalatest.funsuite.AnyFunSuite

class IngredientMatcherTest extends AnyFunSuite {

  private val gelatin = IngredientRecord(
    ingredient_id = "ING004",
    ingredient_name = "gelatin",
    classification = "MUSHBOOH",
    origin = "unknown",
    reason = "Classification depends on source",
    evidence = Seq.empty,
    requires_verification = true,
    is_verified = false
  )

  private val sugar = IngredientRecord(
    ingredient_id = "ING008",
    ingredient_name = "sugar",
    classification = "HALAL",
    origin = "plant",
    reason = "Development testing",
    evidence = Seq.empty,
    requires_verification = false,
    is_verified = false
  )

  private val knownTerms = Map(
    "gelatin" -> gelatin,
    "gelatine" -> gelatin,
    "e441" -> gelatin,
    "sugar" -> sugar,
    "sucrose" -> sugar
  )

  private val flaggedTerms = Seq(
    "gelatin",
    "gelatine",
    "e441"
  )

  private def createMatcher(): IngredientMatcher = {

    val bloom = new BloomFilterManager(
      flaggedTerms.size,
      0.01
    )

    bloom.addAll(flaggedTerms)

    new IngredientMatcher(
      bloom,
      knownTerms,
      term => knownTerms.get(term)
    )
  }

  test("Flagged ingredient must trigger exact lookup") {

    val matcher = createMatcher()

    val result =
      matcher.matchIngredient("gelatin")

    assert(result.bloom_positive)

    assert(result.exact_lookup_performed)

    assert(
      result.matched_ingredient.contains(gelatin)
    )
  }

  test("Ingredient alias must match canonical record") {

    val matcher = createMatcher()

    val result =
      matcher.matchIngredient("gelatine")

    assert(
      result.matched_ingredient
        .exists(_.ingredient_id == "ING004")
    )
  }

  test("E-number must match ingredient record") {

    val matcher = createMatcher()

    val result =
      matcher.matchIngredient("E441")

    assert(result.normalized_term == "e441")

    assert(
      result.matched_ingredient.contains(gelatin)
    )
  }

  test("Known ingredient must retain its classification") {

    val matcher = createMatcher()

    val result =
      matcher.matchIngredient("sugar")

    assert(
      result.matched_ingredient.contains(sugar)
    )
  }

  test("Unknown ingredient must not be classified as halal") {

    val matcher = createMatcher()

    val result =
      matcher.matchIngredient("unknown flavor")

    assert(result.matched_ingredient.isEmpty)
  }

  test("Empty ingredient must not trigger exact lookup") {

    val matcher = createMatcher()

    val result =
      matcher.matchIngredient("   ")

    assert(!result.bloom_positive)

    assert(!result.exact_lookup_performed)

    assert(result.matched_ingredient.isEmpty)
  }

  test("Negative membership must avoid exact lookup") {

    val bloom = new BloomFilterManager(10)

    var lookupCalls = 0

    val matcher = new IngredientMatcher(
      bloom,
      knownTerms,
      term => {
        lookupCalls += 1
        knownTerms.get(term)
      }
    )

    val result =
      matcher.matchIngredient("sugar")

    assert(!result.exact_lookup_performed)

    assert(lookupCalls == 0)

    assert(
      result.matched_ingredient.contains(sugar)
    )
  }

  test("False positive must be resolved by exact lookup") {

    val bloom = new BloomFilterManager(
      1,
      0.99
    )

    bloom.add("gelatin")

    val matcher = new IngredientMatcher(
      bloom,
      knownTerms,
      term => knownTerms.get(term)
    )

    val result =
      matcher.matchIngredient("unknown flavor")

    assert(result.bloom_positive)

    assert(result.exact_lookup_performed)

    assert(result.matched_ingredient.isEmpty)
  }

  test("Reference mismatch must be detected") {

    val bloom = new BloomFilterManager(
      flaggedTerms.size,
      0.01
    )

    bloom.addAll(flaggedTerms)

    val matcher = new IngredientMatcher(
      bloom,
      knownTerms,
      _ => None
    )

    intercept[IllegalStateException] {

      matcher.matchIngredient("gelatin")
    }
  }
}