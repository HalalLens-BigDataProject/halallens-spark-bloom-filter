package classification

import scala.collection.mutable

final class HashSetComparator
    extends Serializable {

  private val ingredients =
    mutable.HashSet.empty[String]

  def add(value: String): Unit = {

    val normalized =
      BloomFilterManager.normalize(value)

    require(
      normalized.nonEmpty,
      "Cannot insert an empty ingredient."
    )

    ingredients.add(normalized)
  }

  def addAll(values: Iterable[String]): Unit = {

    values.foreach(add)
  }

  def contains(value: String): Boolean = {

    ingredients.contains(
      BloomFilterManager.normalize(value)
    )
  }

  def size: Int = {

    ingredients.size
  }
}