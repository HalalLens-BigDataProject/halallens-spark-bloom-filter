package classification

import java.io.File

import com.fasterxml.jackson.core.`type`.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule

import org.scalatest.funsuite.AnyFunSuite

class ProductClassifierTest extends AnyFunSuite {

  private val mapper = new ObjectMapper()
    .registerModule(DefaultScalaModule)

  private val reference = mapper.readValue(
    new File("data/ingredient-reference.json"),
    classOf[IngredientReference]
  )

  private val products = mapper.readValue(
    new File("data/products.json"),
    new TypeReference[Vector[ProductInput]]() {}
  )

  private val expectedResults = mapper.readTree(
    new File("tests/expected-results.json")
  )

  private val bloom = new BloomFilterManager(
    reference.flagged_terms.size,
    0.01
  )

  bloom.addAll(reference.flagged_terms)

  private val matcher = new IngredientMatcher(
    bloom,
    reference.known_terms,
    term => reference.known_terms.get(term)
  )

  private val classifier = new ProductClassifier(
    matcher,
    reference.knowledge_base_version,
    allowTestClassifications = true
  )

  private def productById(id: String): ProductInput = {

    products.find(_.product_id == id).get
  }

  test("All products must match expected classification results") {

    products.foreach { product =>

      val result = classifier.classify(product)

      val expected = expectedResults
        .elements()

      var found = false

      while (expected.hasNext) {

        val item = expected.next()

        if (
          item.path("product_id").asText() ==
            product.product_id
        ) {

          found = true

          assert(
            result.halal_status ==
              item.path("expected_status").asText()
          )

          assert(
            result.flagged_count ==
              item.path("expected_flagged_count").asInt()
          )

          assert(
            result.unknown_ingredients.size ==
              item.path("expected_unknown_count").asInt()
          )
        }
      }

      assert(found)
    }
  }

  test("Known acceptable ingredients must pass in test mode") {

    val result = classifier.classify(
      productById("PRD001")
    )

    assert(result.halal_status == "HALAL")
  }

  test("Haram ingredients must take classification priority") {

    val product = productById("PRD003").copy(
      ingredients = Seq("pork", "gelatin", "unknown flavor")
    )

    val result = classifier.classify(product)

    assert(result.halal_status == "HARAM")
  }

  test("Questionable ingredients must produce MUSHBOOH") {

    val result = classifier.classify(
      productById("PRD002")
    )

    assert(result.halal_status == "MUSHBOOH")
  }

  test("Ingredient aliases must not inflate flagged count") {

    val result = classifier.classify(
      productById("PRD002")
    )

    assert(result.flagged_count == 1)

    assert(
      result.flagged_ingredients.head.ingredient_id ==
        "ING004"
    )
  }

  test("Additives must be included in classification") {

    val result = classifier.classify(
      productById("PRD004")
    )

    assert(result.flagged_count == 1)

    assert(result.halal_status == "MUSHBOOH")
  }

  test("Unknown ingredients must not produce HALAL") {

    val result = classifier.classify(
      productById("PRD005")
    )

    assert(result.halal_status == "MUSHBOOH")

    assert(
      result.unknown_ingredients.contains("unknown flavor")
    )
  }

  test("Missing ingredients must produce MUSHBOOH") {

    val result = classifier.classify(
      productById("PRD008")
    )

    assert(result.halal_status == "MUSHBOOH")
  }

  test("Unverified ingredients must not pass in production mode") {

    val productionClassifier = new ProductClassifier(
      matcher,
      reference.knowledge_base_version,
      allowTestClassifications = false
    )

    val result = productionClassifier.classify(
      productById("PRD001").copy(is_test_data = false)
    )

    assert(result.halal_status == "MUSHBOOH")
  }

  test("Bloom Filter statistics must be consistent") {

    products.foreach { product =>

      val result = classifier.classify(product)

      assert(
        result.bloom_filter_hits +
          result.bloom_filter_misses ==
          result.ingredient_count
      )

      assert(
        result.exact_lookup_count ==
          result.bloom_filter_hits
      )

      assert(result.processing_time_ms >= 0.0)
    }
  }

  test("Product must retain knowledge base version") {

    val result = classifier.classify(
      productById("PRD001")
    )

    assert(
      result.knowledge_base_version ==
        reference.knowledge_base_version
    )
  }

  test("Test mode must not override real product verification") {

    val result = classifier.classify(
      productById("PRD001").copy(is_test_data = false)
    )

    assert(result.halal_status == "MUSHBOOH")
  }
}