package classification

import java.util.Locale

object IngredientNormalizer {

  def normalize(value: String): String = {
    Option(value)
      .getOrElse("")
      .trim
      .toLowerCase(Locale.ROOT)
      .replaceAll("\\s+", " ")
  }

  def candidates(value: String): Seq[String] = {

    val normalized = normalize(value)

    val withoutPrefix =
      normalized.stripPrefix("en:").trim

    val spaced =
      normalize(withoutPrefix.replace('-', ' '))

    Seq(withoutPrefix, spaced)
      .filter(_.nonEmpty)
      .distinct
  }
}
