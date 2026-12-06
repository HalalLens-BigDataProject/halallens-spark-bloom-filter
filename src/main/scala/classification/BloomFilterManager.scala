package classification

import java.util.BitSet
import java.util.Locale

import scala.util.hashing.MurmurHash3

object BloomFilterManager {

  def normalize(value: String): String = {

    value.trim.toLowerCase(Locale.ROOT)
  }

  def calculateBitSize(
      expectedInsertions: Int,
      falsePositiveProbability: Double
  ): Int = {

    require(
      expectedInsertions > 0,
      "Expected insertions must be positive."
    )

    require(
      falsePositiveProbability > 0.0 &&
      falsePositiveProbability < 1.0,
      "False positive probability must be between 0 and 1."
    )

    val ln2 = math.log(2.0)

    val requiredBits = math.ceil(
      -expectedInsertions.toDouble *
        math.log(falsePositiveProbability) /
        (ln2 * ln2)
    )

    require(
      requiredBits <= Int.MaxValue.toDouble,
      "Bloom Filter exceeds supported bit size."
    )

    requiredBits.toInt
  }

  def calculateHashFunctions(
      bitSize: Int,
      expectedInsertions: Int
  ): Int = {

    math.max(
      1,
      math.round(
        bitSize.toDouble /
          expectedInsertions *
          math.log(2.0)
      ).toInt
    )
  }
}


final class BloomFilterManager(
    val expectedInsertions: Int,
    val falsePositiveProbability: Double = 0.01
) extends Serializable {

  import BloomFilterManager._

  val bitSize: Int = calculateBitSize(
    expectedInsertions,
    falsePositiveProbability
  )

  val numberOfHashFunctions: Int =
    calculateHashFunctions(
      bitSize,
      expectedInsertions
    )

  private val bitSet = new BitSet(bitSize)

  private def hashIndexes(
      value: String
  ): Iterator[Int] = {

    val normalized = normalize(value)

    val hash1 = MurmurHash3.stringHash(
      normalized,
      42
    ).toLong

    val secondHash = MurmurHash3.stringHash(
      normalized,
      137
    ).toLong

    val hash2 =
      if (secondHash == 0L) 1L
      else secondHash

    (0 until numberOfHashFunctions)
      .iterator
      .map { i =>

        Math.floorMod(
          hash1 + i.toLong * hash2,
          bitSize.toLong
        ).toInt
      }
  }

  def add(value: String): Unit = {

    val normalized = normalize(value)

    require(
      normalized.nonEmpty,
      "Cannot insert an empty ingredient."
    )

    hashIndexes(normalized)
      .foreach(index => bitSet.set(index))
  }

  def addAll(values: Iterable[String]): Unit = {

    values.foreach(add)
  }

  def mightContain(value: String): Boolean = {

    val normalized = normalize(value)

    if (normalized.isEmpty) {

      false

    } else {

      hashIndexes(normalized)
        .forall(index => bitSet.get(index))
    }
  }

  def setBitCount: Int = {

    bitSet.cardinality()
  }

  def fillRatio: Double = {

    setBitCount.toDouble / bitSize
  }

  def theoreticalMemoryBytes: Long = {

    (bitSize.toLong + 7L) / 8L
  }

  def allocatedBitStorageBytes: Long = {

    bitSet.size().toLong / 8L
  }

  def estimatedFalsePositiveRate: Double = {

    math.pow(
      fillRatio,
      numberOfHashFunctions
    )
  }

  def theoreticalFalsePositiveRate(
      distinctInsertedElements: Int
  ): Double = {

    math.pow(
      1.0 - math.exp(
        -numberOfHashFunctions.toDouble *
          distinctInsertedElements /
          bitSize
      ),
      numberOfHashFunctions
    )
  }

  def printStatistics(): Unit = {

    println(s"Expected insertions: $expectedInsertions")

    println(s"Bit size: $bitSize")

    println(
      s"Hash functions: $numberOfHashFunctions"
    )

    println(
      s"Target false positive rate: $falsePositiveProbability"
    )

    println(s"Set bits: $setBitCount")

    println(f"Fill ratio: $fillRatio%.6f")

    println(
      s"Theoretical memory: $theoreticalMemoryBytes bytes"
    )

    println(
      s"Allocated bit storage: $allocatedBitStorageBytes bytes"
    )

    println(
      f"Estimated false positive rate: $estimatedFalsePositiveRate%.6f"
    )
  }
}