package classification

import java.time.Instant
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import scala.jdk.CollectionConverters._

object KafkaEventCodec {

  private val mapper = new ObjectMapper()
    .registerModule(DefaultScalaModule)

  def decode(json: String): ProductInput = {

    val root = mapper.readTree(json)

    require(
      root != null && root.isObject,
      "Invalid product JSON."
    )

    def text(field: String): String =
      root.path(field).asText(null)

    def strings(field: String): Seq[String] =
      root.path(field)
        .elements()
        .asScala
        .filter(_.isTextual)
        .map(_.asText())
        .toVector

    val barcode = text("barcode")
    val requestId = text("request_id")
    val source = text("source")
    val eventTime = text("event_time")

    require(
      Set("dataset", "scan").contains(source),
      "Invalid product source."
    )

    require(
      eventTime != null,
      "Missing event_time."
    )

    Instant.parse(eventTime)

    val productId =
      if (barcode != null && barcode.trim.nonEmpty)
        barcode
      else if (source == "scan" &&
               requestId != null &&
               requestId.trim.nonEmpty)
        "scan-" + requestId
      else
        throw new IllegalArgumentException(
          "Missing product identifier."
        )

    require(
      source != "scan" ||
      Option(requestId).exists(_.trim.nonEmpty),
      "Scan request must have a request_id."
    )

    ProductInput(
      request_id = requestId,
      product_id = productId,
      barcode = barcode,
      product_name = text("product_name"),
      brand = text("brands"),
      ingredients_text = text("ingredients_text"),
      ingredients = strings("ingredients"),
      additives = strings("e_numbers"),
      source = source,
      created_at = eventTime,
      is_test_data = false,
      countries_tags = strings("countries"),
      event_time = eventTime
    )
  }

  def encode(result: ProductResult): String = {

    val status = result.halal_status match {

      case "HALAL" => "halal"
      case "HARAM" => "haram"
      case "MUSHBOOH" => "mushbooh"
      case "NEEDS_VERIFICATION" => "verification_need"

      case other =>
        throw new IllegalArgumentException(
          s"Unknown status: $other"
        )
    }

    mapper.writeValueAsString(
      Map(
        "barcode" -> result.barcode,
        "product_name" -> result.product_name,
        "status" -> status,
        "ingredients_halal" ->
          result.ingredients_halal,
        "ingredients_haram" ->
          result.ingredients_haram,
        "ingredients_suspect" ->
          result.ingredients_suspect,
        "ingredients_unknown" ->
          result.unknown_ingredients,
        "ingredients_needs_verification" ->
          result.ingredients_needs_verification,
        "event_time" -> result.event_time,
        "request_id" -> result.request_id
      )
    )
  }
}
