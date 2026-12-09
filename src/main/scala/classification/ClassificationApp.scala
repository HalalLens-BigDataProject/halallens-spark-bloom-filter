package classification

import java.io.File
import com.typesafe.config.ConfigFactory
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

object ClassificationApp {

  def main(args: Array[String]): Unit = {

    val config = ConfigFactory
      .parseFile(new File("config/application.conf"))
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

      val matcher = new IngredientMatcher(
        bloom,
        term => elasticsearch.exactIngredientLookup(term)
      )

      val classifier = new ProductClassifier(
        matcher,
        config.getString(
          "elasticsearch.knowledge-base-version"
        )
      )

      val indexer =
        new ProductIndexer(elasticsearch)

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

            val messages = batch
              .select(
                col("value").cast("string").as("json")
              )
              .as[String]
              .collect()
              .toVector

            if (messages.nonEmpty) {

              val startTime = System.nanoTime()

              val products =
                messages.map(KafkaEventCodec.decode)

              val results =
                classifier.classifyAll(products)

              indexer.indexProducts(results)

              val outputMessages =
                results.map { result =>

                  (
                    indexer.documentId(result),
                    KafkaEventCodec.encode(result)
                  )
                }

              spark.createDataset(outputMessages)
                .toDF("key", "value")
                .write
                .format("kafka")
                .option(
                  "kafka.bootstrap.servers",
                  bootstrapServers
                )
                .option("topic", outputTopic)
                .save()

              val elapsedMs =
                (System.nanoTime() - startTime) /
                  1000000.0

              val lookups =
                results.map(_.exact_lookup_count).sum

              val avoided =
                results.map(_.avoided_lookup_count).sum

              val falsePositives =
                results.map(_.bloom_false_positives).sum

              println(s"Batch $batchId completed.")
              println(s"Products: ${results.size}")
              println(s"Exact lookups: $lookups")
              println(s"Avoided lookups: $avoided")
              println(s"False positives: $falsePositives")
              println(f"Batch time: $elapsedMs%.2f ms")

              results
                .groupBy(_.halal_status)
                .toSeq
                .sortBy(_._1)
                .foreach {
                  case (status, items) =>
                    println(s"$status: ${items.size}")
                }
            }
        }
        .start()

      query.awaitTermination()

    } finally {

      spark.stop()
    }
  }
}
