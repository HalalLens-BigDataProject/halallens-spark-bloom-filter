package classification

import org.scalatest.funsuite.AnyFunSuite
import com.fasterxml.jackson.databind.ObjectMapper
import scala.jdk.CollectionConverters._

class DataContractV5Test extends AnyFunSuite {

  private def record(
      name: String,
      status: String,
      requiresCheck: Boolean = false
  ): IngredientRecord = {

    IngredientRecord(
      ingredient_id = name,
      ingredient_name = name,
      classification = status,
      origin = "test",
      reason = "Test fixture",
      evidence = Seq.empty,
      requires_verification = requiresCheck,
      is_verified = false
    )
  }

  private val sugar =
    record("sugar", "HALAL")

  private val records = Map(
    "sugar" -> sugar,
    "sucrose" -> sugar,
    "pork" -> record("pork", "HARAM"),
    "gelatin" -> record("gelatin", "MUSHBOOH"),
    "vitamin" -> record("vitamin", "NEEDS_VERIFICATION"),
    "reviewed ingredient" ->
      record("reviewed ingredient", "HALAL", true)
  )

  private val bloom =
    new BloomFilterManager(records.size, 0.001)

  bloom.addAll(records.keys)

  private val matcher = new IngredientMatcher(
    bloom,
    term => records.get(term)
  )

  private val classifier =
    new ProductClassifier(matcher, "v5-contract-test")

  private def product(
      ingredients: Seq[String],
      additives: Seq[String] = Seq.empty
  ): ProductInput = {

    ProductInput(
      request_id = null,
      product_id = "0000105000011",
      barcode = "0000105000011",
      product_name = "Contract test",
      brand = "Test",
      ingredients_text = "Original ingredients text",
      ingredients = ingredients,
      additives = additives,
      source = "dataset",
      created_at = "2026-12-11T10:00:00Z",
      is_test_data = true,
      event_time = "2026-12-11T10:00:00Z"
    )
  }

  test("Classify ingredients independently of product status") {

    val result = classifier.classify(
      product(
        Seq(
          "en:sugar",
          "en:pork",
          "en:gelatin",
          "en:vitamin",
          "unknown-test-term"
        )
      )
    )

    assert(result.halal_status == "HARAM")
    assert(result.ingredients_halal == Seq("sugar"))
    assert(result.ingredients_haram == Seq("pork"))
    assert(result.ingredients_suspect == Seq("gelatin"))
    assert(result.ingredients_needs_verification == Seq("vitamin"))
    assert(result.unknown_ingredients == Seq("unknown-test-term"))
  }

  test("Aliases and repeated ingredients count once in analytics") {

    val result = classifier.classify(
      product(
        Seq("en:sugar", "en:sucrose", "en:sugar"),
        Seq("en:sugar")
      )
    )

    assert(result.ingredients_halal == Seq("sugar"))
  }

  test("Known unresolved ingredients differ from unknown terms") {

    val result = classifier.classify(
      product(
        Seq("vitamin", "unknown-test-term")
      )
    )

    assert(result.halal_status == "NEEDS_VERIFICATION")
    assert(result.ingredients_needs_verification == Seq("vitamin"))
    assert(result.unknown_ingredients == Seq("unknown-test-term"))
  }

  test("HALAL records requiring verification are not counted as halal") {

    val result = classifier.classify(
      product(Seq("reviewed ingredient"))
    )

    assert(result.halal_status == "NEEDS_VERIFICATION")
    assert(result.ingredients_halal.isEmpty)
    assert(
      result.ingredients_needs_verification ==
        Seq("reviewed ingredient")
    )
  }

  test("Kafka output contains all five ingredient arrays") {

    val result = classifier.classify(
      product(Seq("sugar"))
    )

    val output = new ObjectMapper().readTree(
      KafkaEventCodec.encode(result)
    )

    val fields = Seq(
      "ingredients_halal",
      "ingredients_haram",
      "ingredients_suspect",
      "ingredients_unknown",
      "ingredients_needs_verification"
    )

    fields.foreach { field =>
      assert(output.has(field))
      assert(output.path(field).isArray)
    }

    assert(output.path("ingredients_halal").size() == 1)

    fields.tail.foreach { field =>
      assert(output.path(field).size() == 0)
    }

    assert(output.path("status").asText() == "halal")
  }

  test("Preserve event time and leading barcode zeros") {

    val input = product(Seq("sugar"))
    val result = classifier.classify(input)

    val output = new ObjectMapper().readTree(
      KafkaEventCodec.encode(result)
    )

    assert(output.path("barcode").asText() == input.barcode)
    assert(output.path("event_time").asText() == input.event_time)
    assert(result.ingredients_text == input.ingredients_text)
  }

  test("Empty ingredient information remains unresolved") {

    val result = classifier.classify(
      product(Seq.empty)
    )

    assert(result.halal_status == "NEEDS_VERIFICATION")
    assert(result.ingredients_halal.isEmpty)
    assert(result.ingredients_haram.isEmpty)
    assert(result.ingredients_suspect.isEmpty)
    assert(result.unknown_ingredients.isEmpty)
    assert(result.ingredients_needs_verification.isEmpty)
  }

  test("Bloom metrics remain consistent") {

    val result = classifier.classify(
      product(Seq("sugar", "pork", "unknown-test-term"))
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
  }
}