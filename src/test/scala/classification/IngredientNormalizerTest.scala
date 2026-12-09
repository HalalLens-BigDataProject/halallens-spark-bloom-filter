package classification

import org.scalatest.funsuite.AnyFunSuite

class IngredientNormalizerTest extends AnyFunSuite {

  test("normalize uppercase and whitespace") {
    assert(
      IngredientNormalizer.normalize("  GELATIN  ") ==
        "gelatin"
    )
  }

  test("remove English taxonomy prefix") {
    assert(
      IngredientNormalizer.candidates("en:sugar") ==
        Seq("sugar")
    )
  }

  test("generate spaced ingredient candidate") {
    assert(
      IngredientNormalizer.candidates("en:cocoa-butter") ==
        Seq("cocoa-butter", "cocoa butter")
    )
  }

  test("normalize E-number") {
    assert(
      IngredientNormalizer.candidates("EN:E471") ==
        Seq("e471")
    )
  }

  test("preserve original chemical name") {
    assert(
      IngredientNormalizer.candidates(
        "en:4-hexylresorcinol"
      ).head == "4-hexylresorcinol"
    )
  }

  test("handle empty input") {
    assert(
      IngredientNormalizer.candidates("").isEmpty
    )
  }

  test("handle null input") {
    assert(
      IngredientNormalizer.candidates(null).isEmpty
    )
  }

  test("preserve unsupported language prefix") {
    assert(
      IngredientNormalizer.candidates("fr:sucre").head ==
        "fr:sucre"
    )
  }

  test("normalize repeated spaces") {
    assert(
      IngredientNormalizer.candidates("cocoa   butter") ==
        Seq("cocoa butter")
    )
  }
}
