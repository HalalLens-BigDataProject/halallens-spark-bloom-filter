package classification

import org.scalatest.funsuite.AnyFunSuite

class ElasticsearchClientTest extends AnyFunSuite {

  private val client =
    new ElasticsearchClient()

  test("Elasticsearch connection must succeed") {

    assert(client.ping())
  }

  test("Knowledge base must contain 10 ingredients") {

    assert(
      client.count("knowledge-base") == 10L
    )
  }

  test("Canonical ingredient lookup must succeed") {

    val result =
      client.exactIngredientLookup("gelatin")

    assert(
      result.exists(
        _.ingredient_id == "ING004"
      )
    )
  }

  test("Alias lookup must succeed") {

    val result =
      client.exactIngredientLookup("pork fat")

    assert(
      result.exists(
        _.classification == "HARAM"
      )
    )
  }

  test("E-number lookup must succeed") {

    val result =
      client.exactIngredientLookup("E441")

    assert(
      result.exists(
        _.ingredient_id == "ING004"
      )
    )
  }

  test("Unknown ingredient must return None") {

    val result =
      client.exactIngredientLookup("unknown flavor")

    assert(result.isEmpty)
  }
}