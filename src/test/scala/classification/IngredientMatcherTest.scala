package classification

import org.scalatest.funsuite.AnyFunSuite

class IngredientMatcherTest extends AnyFunSuite {

  private val client =
    new ElasticsearchClient()

  private lazy val bloom =
    KnowledgeBaseLoader.buildBloomFilter(client)

  private lazy val matcher =
    new IngredientMatcher(
      bloom,
      term => client.exactIngredientLookup(term)
    )

  test("Open Food Facts gelatin tag must resolve") {

    val result =
      matcher.matchIngredient("en:gelatin")

    assert(result.bloom_positive)

    assert(result.exact_lookup_performed)

    assert(result.matched_ingredient.exists(
      _.classification == "MUSHBOOH"
    ))
  }

  test("Known halal ingredient must trigger exact lookup") {

    val result =
      matcher.matchIngredient("en:sugar")

    assert(result.exact_lookup_performed)

    assert(result.matched_ingredient.exists(
      _.classification == "HALAL"
    ))
  }

  test("Known haram ingredient must resolve") {

    val result =
      matcher.matchIngredient("en:pork")

    assert(result.matched_ingredient.exists(
      _.classification == "HARAM"
    ))
  }

  test("E-number must resolve after prefix removal") {

    val result =
      matcher.matchIngredient("en:e471")

    assert(result.normalized_term == "e471")

    assert(result.matched_ingredient.nonEmpty)
  }

  test("Alias must resolve to the canonical record") {

    val byName =
      matcher.matchIngredient("en:gelatin")

    val byAlias =
      matcher.matchIngredient("en:gelatine")

    assert(byName.matched_ingredient.nonEmpty)

    assert(
      byName.matched_ingredient.map(_.ingredient_id) ==
      byAlias.matched_ingredient.map(_.ingredient_id)
    )
  }

  test("Hyphenated ingredient must support spaced lookup") {

    val expected =
      client.exactIngredientLookup("cocoa butter")

    assert(expected.nonEmpty)

    val result =
      matcher.matchIngredient("en:cocoa-butter")

    assert(result.matched_ingredient == expected)
  }

  test("Unknown ingredient must not receive a classification") {

    val result = matcher.matchIngredient(
      "en:halallens-nonexistent-ingredient-987654"
    )

    assert(result.matched_ingredient.isEmpty)
  }

  test("Empty ingredient must avoid Elasticsearch") {

    val result =
      matcher.matchIngredient("  ")

    assert(!result.bloom_positive)

    assert(result.exact_lookup_requests == 0)

    assert(result.matched_ingredient.isEmpty)
  }

  test("Negative membership must skip exact lookup") {

    val emptyFilter =
      new BloomFilterManager(10)

    var lookupCalls = 0

    val isolatedMatcher =
      new IngredientMatcher(
        emptyFilter,
        _ => {
          lookupCalls += 1
          None
        }
      )

    val result =
      isolatedMatcher.matchIngredient("unknown")

    assert(lookupCalls == 0)

    assert(!result.bloom_positive)

    assert(result.exact_lookup_requests == 0)
  }

  test("False positive must be rejected by exact lookup") {

    val smallFilter =
      new BloomFilterManager(1, 0.99)

    smallFilter.add("gelatin")

    val isolatedMatcher =
      new IngredientMatcher(
        smallFilter,
        _ => None
      )

    val result =
      isolatedMatcher.matchIngredient("unknown")

    assert(result.bloom_positive)

    assert(result.exact_lookup_performed)

    assert(result.matched_ingredient.isEmpty)
  }

  test("Elasticsearch failures must not become unknown results") {

    val isolatedMatcher =
      new IngredientMatcher(
        bloom,
        _ => throw new IllegalStateException(
          "Elasticsearch unavailable"
        )
      )

    intercept[IllegalStateException] {
      isolatedMatcher.matchIngredient("gelatin")
    }
  }

  test("Different matching records must be marked ambiguous") {

    val sugar =
      client.exactIngredientLookup("sugar").get

    val gelatin =
      client.exactIngredientLookup("gelatin").get

    val filter =
      new BloomFilterManager(2)

    filter.addAll(
      Seq("test-name", "test name")
    )

    val isolatedMatcher =
      new IngredientMatcher(
        filter,
        term =>
          if (term == "test-name") Some(sugar)
          else Some(gelatin)
      )

    val result =
      isolatedMatcher.matchIngredient("en:test-name")

    assert(result.ambiguous)

    assert(result.matched_ingredient.isEmpty)

    assert(result.exact_lookup_requests == 2)
  }
}
