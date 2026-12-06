package classification

import org.scalatest.funsuite.AnyFunSuite

class BloomFilterTest extends AnyFunSuite {

  private val ingredients = Seq(
    "gelatin",
    "gelatine",
    "e441",
    "pork",
    "lard"
  )

  test("Bloom Filter must contain all inserted terms") {

    val bloom = new BloomFilterManager(
      ingredients.size,
      0.01
    )

    bloom.addAll(ingredients)

    ingredients.foreach { ingredient =>

      assert(
        bloom.mightContain(ingredient)
      )
    }
  }

  test("Bloom Filter must normalize ingredient names") {

    val bloom = new BloomFilterManager(
      ingredients.size,
      0.01
    )

    bloom.addAll(ingredients)

    assert(bloom.mightContain("  GELATIN  "))

    assert(bloom.mightContain("E441"))
  }

  test("Bloom Filter must reject empty queries") {

    val bloom = new BloomFilterManager(10)

    assert(!bloom.mightContain(""))

    assert(!bloom.mightContain("   "))
  }

  test("Empty Bloom Filter must return negative results") {

    val bloom = new BloomFilterManager(10)

    assert(!bloom.mightContain("gelatin"))

    assert(!bloom.mightContain("pork"))
  }

  test("Bloom Filter parameters must be valid") {

    val bloom = new BloomFilterManager(
      21,
      0.01
    )

    assert(bloom.bitSize == 202)

    assert(bloom.numberOfHashFunctions == 7)
  }

  test("Invalid expected insertions must be rejected") {

    intercept[IllegalArgumentException] {

      new BloomFilterManager(0)
    }
  }

  test("Invalid false positive probability must be rejected") {

    intercept[IllegalArgumentException] {

      new BloomFilterManager(21, 0.0)
    }

    intercept[IllegalArgumentException] {

      new BloomFilterManager(21, 1.0)
    }
  }

  test("HashSet must provide exact membership results") {

    val exact = new HashSetComparator

    exact.addAll(ingredients)

    assert(exact.contains("gelatin"))

    assert(exact.contains("E441"))

    assert(!exact.contains("unknown ingredient"))
  }

  test("Bloom Filter must have no false negatives against HashSet") {

    val exact = new HashSetComparator

    val bloom = new BloomFilterManager(
      ingredients.size,
      0.01
    )

    exact.addAll(ingredients)

    bloom.addAll(ingredients)

    ingredients.foreach { ingredient =>

      assert(exact.contains(ingredient))

      assert(bloom.mightContain(ingredient))
    }
  }
}