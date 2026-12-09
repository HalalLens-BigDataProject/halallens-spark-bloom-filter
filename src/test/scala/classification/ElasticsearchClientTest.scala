package classification

import org.scalatest.funsuite.AnyFunSuite

class ElasticsearchClientTest extends AnyFunSuite {

  private val client = new ElasticsearchClient()

  test("Elasticsearch connection must succeed") {
    assert(client.ping())
  }

  test("Active knowledge base contains 773 records") {
    assert(client.count("knowledge-base-v1") == 773L)
  }

  test("Canonical ingredient lookup must succeed") {
    val result =
      client.exactIngredientLookup("gelatin")

    assert(result.exists(
      _.classification == "MUSHBOOH"
    ))
  }

  test("Halal ingredient lookup must succeed") {
    val result =
      client.exactIngredientLookup("sugar")

    assert(result.exists(
      _.classification == "HALAL"
    ))
  }

  test("Haram ingredient lookup must succeed") {
    val result =
      client.exactIngredientLookup("pork")

    assert(result.exists(
      _.classification == "HARAM"
    ))
  }

  test("Alias and E-number resolve to the same record") {

    val byName =
      client.exactIngredientLookup("gelatin")

    val byAlias =
      client.exactIngredientLookup("gelatine")

    val byCode =
      client.exactIngredientLookup("e441")

    assert(byName.nonEmpty)

    assert(
      byName.map(_.ingredient_id) ==
      byAlias.map(_.ingredient_id)
    )

    assert(
      byName.map(_.ingredient_id) ==
      byCode.map(_.ingredient_id)
    )
  }

  test("Unknown ingredient must return None") {
    assert(
      client.exactIngredientLookup(
        "halallens-nonexistent-ingredient-987654"
      ).isEmpty
    )
  }
}
