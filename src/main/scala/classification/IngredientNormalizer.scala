package classification

import java.util.Locale
import java.text.Normalizer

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

    val compatible = normalize(
      Normalizer.normalize(
        normalized,
        Normalizer.Form.NFKC
      )
    )

    def variants(term: String): Seq[String] = {

      val withoutPrefix =
        term.stripPrefix("en:").trim

      val spaced =
        normalize(withoutPrefix.replace('-', ' '))

      Seq(withoutPrefix, spaced)
    }

    (variants(normalized) ++ variants(compatible))
      .filter(_.nonEmpty)
      .distinct
  }
}