package classification

import org.scalatest.funsuite.AnyFunSuite

class KnowledgeBaseLoaderTest extends AnyFunSuite {

  private val client = new ElasticsearchClient()

  private lazy val terms =
    KnowledgeBaseLoader.loadTerms(client)

  private lazy val bloom = {

    val filter = new BloomFilterManager(
      terms.size,
      0.01
    )

    filter.addAll(terms)

    filter
  }

  test("Load all 1179 known terms from Elasticsearch") {
    assert(terms.size == 1179)
  }

  test("Loaded lookup terms must be unique") {
    assert(terms.distinct.size == terms.size)
  }

  test("Include canonical names aliases and E-numbers") {
    assert(terms.contains("gelatin"))
    assert(terms.contains("gelatine"))
    assert(terms.contains("e441"))
  }

  test("Include all classification categories") {
    assert(terms.contains("sugar"))
    assert(terms.contains("pork"))
    assert(terms.contains("gelatin"))
  }

  test("Bloom Filter must contain every known term") {

    val falseNegatives =
      terms.count(term => !bloom.mightContain(term))

    println(s"False negatives: $falseNegatives")

    assert(falseNegatives == 0)
  }

  test("Bloom Filter must have valid parameters") {

    assert(bloom.bitSize > 0)
    assert(bloom.numberOfHashFunctions == 7)

    bloom.printStatistics()
  }

  test("Initialize Bloom Filter directly from Elasticsearch") {

    val initialized =
      KnowledgeBaseLoader.buildBloomFilter(client)

    assert(terms.forall(initialized.mightContain))
  }
}
