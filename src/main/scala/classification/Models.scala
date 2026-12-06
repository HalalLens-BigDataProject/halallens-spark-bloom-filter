package classification

case class Evidence(
    title: String,
    source: String,
    url: String,
    description: String
)

case class IngredientRecord(
    ingredient_id: String,
    ingredient_name: String,
    classification: String,
    origin: String,
    reason: String,
    evidence: Seq[Evidence],
    requires_verification: Boolean,
    is_verified: Boolean
)

case class IngredientReference(
    knowledge_base_version: String,
    exported_at: String,
    total_ingredients: Int,
    total_known_terms: Int,
    total_flagged_terms: Int,
    classification_counts: Map[String, Int],
    flagged_terms: Seq[String],
    known_terms: Map[String, IngredientRecord]
)

case class ProductInput(
    request_id: String,
    product_id: String,
    barcode: String,
    product_name: String,
    brand: String,
    ingredients_text: String,
    ingredients: Seq[String],
    additives: Seq[String],
    source: String,
    created_at: String,
    is_test_data: Boolean
)

case class IngredientMatch(
    input_term: String,
    normalized_term: String,
    bloom_positive: Boolean,
    exact_lookup_performed: Boolean,
    matched_ingredient: Option[IngredientRecord]
)

case class FlaggedIngredient(
    ingredient_id: String,
    name: String,
    classification: String,
    origin: String,
    reason: String,
    is_verified: Boolean,
    evidence: Seq[Evidence]
)

case class ProductResult(
    request_id: String,
    product_id: String,
    barcode: String,
    product_name: String,
    brand: String,
    ingredients_text: String,
    ingredients: Seq[String],
    additives: Seq[String],
    source: String,
    halal_status: String,
    flagged_ingredients: Seq[FlaggedIngredient],
    unknown_ingredients: Seq[String],
    reasons: Seq[String],
    ingredient_count: Int,
    flagged_count: Int,
    bloom_filter_hits: Int,
    bloom_filter_misses: Int,
    exact_lookup_count: Int,
    processing_time_ms: Double,
    is_test_data: Boolean,
    knowledge_base_version: String,
    created_at: String,
    analyzed_at: String
)

object ClassificationStatus {

  val HALAL = "HALAL"

  val HARAM = "HARAM"

  val MUSHBOOH = "MUSHBOOH"

  val NEEDS_VERIFICATION = "NEEDS_VERIFICATION"
}