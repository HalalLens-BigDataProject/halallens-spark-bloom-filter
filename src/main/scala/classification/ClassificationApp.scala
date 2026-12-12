package classification

import java.io.File
import com.typesafe.config.ConfigFactory
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

object ClassificationApp {

  def main(args: Array[String]): Unit = {

    val config = ConfigFactory
      .parseFile(new File(sys.props.getOrElse("config.file", "config/application.conf")))
      .resolve()
      .getConfig("halallens")

    val spark = SparkSession.builder()
      .appName(config.getString("spark.app-name"))
      .master(config.getString("spark.master"))
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions",
        config.getInt("spark.shuffle-partitions"))
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel(
      config.getString("spark.log-level")
    )

    try {

      import spark.implicits._

      val elasticsearch = new ElasticsearchClient(
        baseUrl =
          config.getString("elasticsearch.url"),
        knowledgeBaseIndex =
          config.getString(
            "elasticsearch.knowledge-base-index"
          ),
        productsIndex =
          config.getString("elasticsearch.products-index"),
        timeoutSeconds =
          config.getInt("elasticsearch.timeout-seconds")
      )

      require(
        elasticsearch.ping(),
        "Elasticsearch connection failed."
      )

      val bloom =
        KnowledgeBaseLoader.buildBloomFilter(
          elasticsearch,
          config.getDouble(
            "bloom-filter.false-positive-probability"
          )
        )

      println("Bloom Filter initialized successfully.")
      bloom.printStatistics()

      val broadcastBloom =
        spark.sparkContext.broadcast(bloom)

      val esUrl =
        config.getString("elasticsearch.url")

      val kbIndex =
        config.getString("elasticsearch.knowledge-base-index")

      val productsIndex =
        config.getString("elasticsearch.products-index")

      val timeout =
        config.getInt("elasticsearch.timeout-seconds")

      val kbVersion =
        config.getString("elasticsearch.knowledge-base-version")

      val partitionCount = 4

      val metricsRunId =
        java.util.UUID.nameUUIDFromBytes(
          (
            productsIndex + "|" +
            config.getString("streaming.checkpoint-directory")
          ).getBytes(java.nio.charset.StandardCharsets.UTF_8)
        ).toString

      val bootstrapServers =
        config.getString("kafka.bootstrap-servers")

      val inputTopic =
        config.getString("kafka.input-topic")

      val outputTopic =
        config.getString("kafka.output-topic")

      val input = spark.readStream
        .format("kafka")
        .option(
          "kafka.bootstrap.servers",
          bootstrapServers
        )
        .option("subscribe", inputTopic)
        .option(
          "startingOffsets",
          config.getString("kafka.starting-offsets")
        )
        .option(
          "maxOffsetsPerTrigger",
          config.getInt("kafka.max-offsets-per-trigger")
        )
        .option("failOnDataLoss", "true")
        .load()

      println(s"Listening to Kafka topic: $inputTopic")
      println(s"Publishing results to: $outputTopic")

      val query = input.writeStream
        .queryName("halallens-classification")
        .option(
          "checkpointLocation",
          config.getString(
            "streaming.checkpoint-directory"
          )
        )
        .trigger(
          Trigger.ProcessingTime(
            config.getString("streaming.trigger-interval")
          )
        )
        .foreachBatch {

          (batch: DataFrame, batchId: Long) =>

            val startTime = System.nanoTime()

            val results = batch
              .select(col("value").cast("string").as("json"))
              .as[String]
              .repartition(partitionCount)
              .mapPartitions { messages =>

                val client = new ElasticsearchClient(
                  baseUrl = esUrl,
                  knowledgeBaseIndex = kbIndex,
                  productsIndex = productsIndex,
                  timeoutSeconds = timeout
                )

                val matcher = new IngredientMatcher(
                  broadcastBloom.value,
                  term => client.exactIngredientLookup(term)
                )

                val classifier =
                  new ProductClassifier(matcher, kbVersion)

                messages.map { message =>

                  classifier.classify(
                    KafkaEventCodec.decode(message)
                  )
                }
              }
              .persist(
                org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK
              )

            try {

              val productCount = results.count()

              if (productCount > 0) {

                results.foreachPartition {
                  (partition: Iterator[ProductResult]) =>

                    val client = new ElasticsearchClient(
                      baseUrl = esUrl,
                      knowledgeBaseIndex = kbIndex,
                      productsIndex = productsIndex,
                      timeoutSeconds = timeout
                    )

                    val indexer = new ProductIndexer(client)

                    partition.grouped(200).foreach { group =>
                      indexer.indexProducts(group)
                    }
                }

                results.map { result =>

                  val key =
                    if (result.is_test_data)
                      "test-" + result.product_id
                    else if (result.source == "scan")
                      "scan-" + result.request_id
                    else
                      "product-" + result.product_id

                  (key, KafkaEventCodec.encode(result))

                }.toDF("key", "value")
                  .write
                  .format("kafka")
                  .option(
                    "kafka.bootstrap.servers",
                    bootstrapServers
                  )
                  .option("topic", outputTopic)
                  .save()

                val metrics = results.agg(
                  sum("exact_lookup_count"),
                  sum("avoided_lookup_count"),
                  sum("bloom_false_positives")
                ).first()

                val elapsedMs =
                  (System.nanoTime() - startTime) / 1000000.0

                try {
                  val containsTestData =
                    results.filter(col("is_test_data") === true)
                      .limit(1)
                      .count() > 0

                  PipelineMetricsWriter.write(
                    baseUrl = esUrl,
                    productsIndex = productsIndex,
                    runId = metricsRunId,
                    batchId = batchId,
                    knowledgeBaseVersion = kbVersion,
                    productCount = productCount,
                    exactLookups = metrics.getLong(0),
                    avoidedLookups = metrics.getLong(1),
                    falsePositives = metrics.getLong(2),
                    elapsedMs = elapsedMs,
                    isTestData = containsTestData
                  )
                } catch {
                  case scala.util.control.NonFatal(error) =>
                    System.err.println(
                      "Pipeline metrics warning: " +
                      error.getMessage
                    )
                }

                println(s"Batch $batchId completed.")
                println(s"Products: $productCount")
                println(s"Partitions: $partitionCount")
                println(s"Exact lookups: ${metrics.getLong(0)}")
                println(s"Avoided lookups: ${metrics.getLong(1)}")
                println(s"False positives: ${metrics.getLong(2)}")
                println(f"Batch time: $elapsedMs%.2f ms")

                results.groupBy("halal_status")
                  .count()
                  .show(false)
              }

            } finally {

              results.unpersist()
            }
        }
        .start()

      query.awaitTermination()

    } finally {

      spark.stop()
    }
  }
}
