package classification

import org.scalatest.funsuite.AnyFunSuite

class ProductClassifierTest extends AnyFunSuite {

  private val client =
    new ElasticsearchClient()

  private lazy val bloom =
    KnowledgeBaseLoader.buildBloomFilter(client)

  private lazy val matcher =
    new IngredientMatcher(
      bloom,
      term => client.exactIngredientLookup(term)
    )

  private lazy val classifier =
    new ProductClassifier(
      matcher,
      "integration-test"
    )

  private def product(
      ingredients: Seq[String],
      additives: Seq[String] = Seq.empty
  ): ProductInput = {

    ProductInput(
      request_id = null,
      product_id = "test-product",
      barcode = "0000105000011",
      product_name = "Classification test",
      brand = "Test",
      ingredients_text = "",
      ingredients = ingredients,
      additives = additives,
      source = "dataset",
      created_at = "2026-12-09T10:00:00Z",
      is_test_data = true,
      countries_tags = Seq("en:france"),
      event_time = "2026-12-09T10:00:00Z"
    )
  }

  test("Known acceptable ingredients produce reference HALAL") {

    val result = classifier.classify(
      product(Seq("en:sugar"))
    )

    assert(result.halal_status == "HALAL")
    assert(result.unknown_ingredient_count == 0)
  }

  test("Known haram ingredient produces HARAM") {

    val result = classifier.classify(
      product(Seq("en:pork", "en:sugar"))
    )

    assert(result.halal_status == "HARAM")
  }

  test("Gelatin produces MUSHBOOH") {

    val result = classifier.classify(
      product(Seq("en:gelatin", "en:sugar"))
    )

    assert(result.halal_status == "MUSHBOOH")
  }

  test("Unknown ingredient requires verification") {

    val result = classifier.classify(
      product(Seq(
        "en:sugar",
        "en:halallens-nonexistent-987654"
      ))
    )

    assert(result.halal_status == "NEEDS_VERIFICATION")
    assert(result.unknown_ingredient_count == 1)
  }

  test("Empty ingredient information requires verification") {

    val result = classifier.classify(
      product(Seq.empty)
    )

    assert(result.halal_status == "NEEDS_VERIFICATION")
    assert(result.ingredient_count == 0)
  }

  test("HARAM has highest priority") {

    val result = classifier.classify(
      product(Seq(
        "en:pork",
        "en:gelatin",
        "en:halallens-nonexistent-987654"
      ))
    )

    assert(result.halal_status == "HARAM")
  }

  test("MUSHBOOH takes priority over unknown ingredients") {

    val result = classifier.classify(
      product(Seq(
        "en:gelatin",
        "en:halallens-nonexistent-987654"
      ))
    )

    assert(result.halal_status == "MUSHBOOH")
  }

  test("Additives are included in classification") {

    val result = classifier.classify(
      product(
        Seq("en:sugar"),
        Seq("en:e471")
      )
    )

    assert(result.halal_status == "MUSHBOOH")
    assert(result.ingredient_count == 2)
  }

  test("Repeated ingredients are counted once") {

    val result = classifier.classify(
      product(
        Seq("en:sugar", "en:e471", "en:sugar"),
        Seq("en:e471")
      )
    )

    assert(result.ingredient_count == 2)
  }

  test("Aliases do not inflate flagged record count") {

    val result = classifier.classify(
      product(Seq(
        "en:gelatin",
        "en:gelatine",
        "en:e441"
      ))
    )

    assert(result.flagged_count == 1)
    assert(result.matched_ingredient_count == 3)
  }

  test("Candidate-level Bloom metrics are consistent") {

    val result = classifier.classify(
      product(Seq(
        "en:cocoa-butter",
        "en:gelatin",
        "en:halallens-nonexistent-987654"
      ))
    )

    assert(
      result.bloom_filter_hits ==
        result.exact_lookup_count
    )

    assert(
      result.bloom_filter_misses ==
        result.avoided_lookup_count
    )

    assert(
      result.matched_ingredient_count +
      result.unknown_ingredient_count ==
      result.ingredient_count
    )

    assert(
      result.bloom_false_positives <=
      result.exact_lookup_count
    )

    assert(result.processing_time_ms >= 0.0)
  }

  test("Product metadata must be preserved") {

    val input =
      product(Seq("en:sugar"))

    val result =
      classifier.classify(input)

    assert(result.barcode == input.barcode)
    assert(result.request_id == null)
    assert(result.event_time == input.event_time)
    assert(result.countries_tags == input.countries_tags)
    assert(result.knowledge_base_version == "integration-test")
  }

  test("Unverified reference evidence remains visible") {

    val result = classifier.classify(
      product(Seq("en:sugar"))
    )

    assert(result.requires_verification)

    assert(result.reasons.exists(
      _.contains("not independently verified")
    ))
  }

  test("Null ingredient arrays require verification") {

    val result = classifier.classify(
      product(null, null)
    )

    assert(result.halal_status == "NEEDS_VERIFICATION")
  }

  test("Ambiguous matching requires verification") {

    val sugar =
      client.exactIngredientLookup("sugar").get

    val gelatin =
      client.exactIngredientLookup("gelatin").get

    val filter = new BloomFilterManager(2)

    filter.addAll(Seq("test-name", "test name"))

    val ambiguousMatcher =
      new IngredientMatcher(
        filter,
        term =>
          if (term == "test-name") Some(sugar)
          else Some(gelatin)
      )

    val isolatedClassifier =
      new ProductClassifier(
        ambiguousMatcher,
        "unit-test"
      )

    val result = isolatedClassifier.classify(
      product(Seq("en:test-name"))
    )

    assert(result.halal_status == "NEEDS_VERIFICATION")

    assert(result.reasons.exists(
      _.contains("Ambiguous ingredient")
    ))
  }
}
