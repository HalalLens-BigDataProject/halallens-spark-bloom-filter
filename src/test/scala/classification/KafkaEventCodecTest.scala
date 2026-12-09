package classification

import org.scalatest.funsuite.AnyFunSuite
import com.fasterxml.jackson.databind.ObjectMapper

class KafkaEventCodecTest extends AnyFunSuite {

  private val json = """
    {
      "barcode": "0000105000011",
      "product_name": "Codec test",
      "brands": "Example",
      "countries": ["en:france"],
      "ingredients": ["en:sugar", "en:e471"],
      "e_numbers": ["en:e471"],
      "event_time": "2026-12-09T10:00:00Z",
      "request_id": null,
      "source": "dataset"
    }
  """

  test("Decode cleaning output contract") {

    val product = KafkaEventCodec.decode(json)

    assert(product.barcode == "0000105000011")
    assert(product.product_id == product.barcode)
    assert(product.brand == "Example")
    assert(product.ingredients.size == 2)
    assert(product.additives == Seq("en:e471"))
    assert(product.countries_tags == Seq("en:france"))
    assert(product.request_id == null)
    assert(!product.is_test_data)
  }

  test("Preserve original event time") {

    val product = KafkaEventCodec.decode(json)

    assert(
      product.event_time == "2026-12-09T10:00:00Z"
    )
  }

  test("Reject missing event time") {

    intercept[IllegalArgumentException] {
      KafkaEventCodec.decode(
        json.replace(
          "\"2026-12-09T10:00:00Z\"",
          "null"
        )
      )
    }
  }

  test("Reject missing dataset barcode") {

    intercept[IllegalArgumentException] {
      KafkaEventCodec.decode(
        json.replace("\"0000105000011\"", "null")
      )
    }
  }

  test("Encode windowed streaming output contract") {

    val client = new ElasticsearchClient()

    val bloom =
      KnowledgeBaseLoader.buildBloomFilter(client)

    val matcher = new IngredientMatcher(
      bloom,
      term => client.exactIngredientLookup(term)
    )

    val classifier =
      new ProductClassifier(matcher, "codec-test")

    val result = classifier.classify(
      KafkaEventCodec.decode(json)
    )

    val output = new ObjectMapper().readTree(
      KafkaEventCodec.encode(result)
    )

    assert(output.path("status").asText() == "mushbooh")
    assert(output.path("ingredients_suspect").size() == 1)
    assert(output.path("ingredients_unknown").size() == 0)
    assert(output.path("request_id").isNull)
    assert(
      output.path("event_time").asText() ==
        "2026-12-09T10:00:00Z"
    )
  }
}
