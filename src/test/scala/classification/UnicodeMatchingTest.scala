package classification

import org.scalatest.funsuite.AnyFunSuite

class UnicodeMatchingTest extends AnyFunSuite {

  test("Resolve compatibility ligatures") {

    val candidates =
      IngredientNormalizer.candidates(
        "en:modi\uFB01ed-corn-starch"
      )

    assert(candidates.contains("modified corn starch"))
  }

  test("Preserve language prefixes") {

    val candidates =
      IngredientNormalizer.candidates("fr:sel-noir")

    assert(candidates.contains("fr:sel noir"))
  }

  test("Preserve additive subtype identity") {

    val candidates =
      IngredientNormalizer.candidates("en:E160b(i)")

    assert(candidates.contains("e160b(i)"))
    assert(!candidates.contains("e160b"))
  }

  test("Preserve original matching candidates") {

    assert(
      IngredientNormalizer.candidates("en:corn-starch") ==
        Seq("corn-starch", "corn starch")
    )
  }

  test("Do not collapse distinct additive subtypes") {

    val first =
      IngredientNormalizer.candidates("en:E160b(i)")

    val second =
      IngredientNormalizer.candidates("en:E160b(ii)")

    assert(first.toSet.intersect(second.toSet).isEmpty)
  }
}