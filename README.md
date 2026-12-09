# HalalLens — Spark Bloom Filter Classification

A probabilistic ingredient membership and product classification component developed for HalalLens, an academic Big Data Engineering project.

The system combines Bloom filters, Apache Spark Structured Streaming, Kafka, and Elasticsearch to support efficient ingredient analysis and evidence-based product classification.

## 1. Project Objectives

- Reduce unnecessary Elasticsearch lookup requests using a probabilistic data structure.
- Process real product records using Spark Structured Streaming.
- Perform exact ingredient verification against a versioned knowledge base.
- Classify products according to known ingredient information.
- Evaluate memory consumption, false positives, lookup efficiency, and execution time.
- Compare Bloom filters with exact membership structures.
- Support reproducible experiments and streaming recovery.

## 2. System Architecture

```text
Open Food Facts Dataset
          |
          v
Kafka Producer
          |
          v
products-raw
          |
          v
Spark Cleaning
          |
          v
products-clean
          |
          v
Spark Classification
          |
          +-- Ingredient Normalization
          |
          +-- Bloom Filter Membership Check
          |
          +-- Exact Elasticsearch Lookup
          |
          +-- Product Classification
          |
          +-- Elasticsearch Product Indexing
          |
          v
products-classified-v4
          |
          v
Downstream Analytics
```

This repository implements the probabilistic membership, exact lookup, classification, evaluation, and classified-product indexing stages.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Scala 2.13 | Implementation language |
| Apache Spark 3.4.4 | Parallel processing and Structured Streaming |
| Apache Kafka 3.9.1 | Streaming communication |
| Elasticsearch 8.13.4 | Knowledge base and product storage |
| Java 17 | Runtime environment |
| sbt 1.11.7 | Build and testing |
| Python | Benchmark analysis and evaluation utilities |
| Docker | Local infrastructure |

## 4. Why Bloom Filter?

Ingredient classification requires checking whether ingredient terms exist in the knowledge base.

Performing an Elasticsearch request for every candidate term introduces unnecessary network communication and lookup overhead.

A Bloom filter provides a memory-efficient probabilistic membership check before executing an exact lookup.

### Membership Decisions

| Bloom Filter Result | Action |
|---|---|
| Negative | Skip Elasticsearch lookup |
| Positive | Perform exact Elasticsearch lookup |

A negative result indicates that the term is absent from the current filter snapshot.

A positive result indicates possible membership and must be verified using Elasticsearch.

The Bloom filter does not determine ingredient classifications or replace the knowledge base.

### Advantages

- Compact bit-array representation.
- Efficient membership checking.
- Reduced external lookup requests.
- Suitable for large membership sets.
- Supports broadcasting to Spark workers.

### Limitations

- False positives are possible.
- Standard Bloom filters do not support direct deletion.
- Stored values cannot be retrieved from the filter.
- The filter must be rebuilt when its source knowledge base changes.

## 5. Bloom Filter Implementation

The implementation uses a Java BitSet and MurmurHash3-based double hashing.

### Parameter Selection

Let:

- n represent the expected number of unique terms.
- p represent the target false positive probability.
- m represent the bit-array size.
- k represent the number of hash functions.

The required bit-array size is calculated as:

```text
m = ceil(-(n × ln(p)) / (ln(2)²))
```

The optimal number of hash functions is approximated as:

```text
k = round((m / n) × ln(2))
```

The theoretical false positive probability is approximated by:

```text
P(FP) ≈ (1 - exp(-kn/m))^k
```

Double hashing generates the required bit positions from two base hash values.

```text
index(i) = floorMod(h1 + i × h2, m)
```

Insertion sets the calculated bit positions.

Membership checking verifies that all corresponding positions are set.

### Active Configuration

| Parameter | Value |
|---|---:|
| Knowledge base | V4 |
| Expected insertions | 6,042 |
| Target FPR | 0.001 |
| Bit-array size | 86,870 bits |
| Hash functions | 10 |
| Set bits | 43,456 |
| Fill ratio | 0.500242 |
| Theoretical bit storage | 10,859 bytes |
| Allocated bit storage | 10,864 bytes |
| Estimated FPR | 0.000981 |

Allocated bit storage excludes other JVM and Spark object overhead.

## 6. Knowledge Base Integration

The knowledge base is maintained in the separate `halallens-elasticsearch` repository.

| Version | Ingredient Records | Unique Lookup Terms |
|---|---:|---:|
| V1 | 773 | 1,179 |
| V2 | 795 | 1,210 |
| V3 | 847 | 1,262 |
| V4 | 3,480 | 6,042 |

The Bloom filter includes all known normalized ingredient names, aliases, and E-numbers, rather than only flagged ingredients.

During initialization, the application:

1. Loads ingredient records from Elasticsearch.
2. Extracts searchable ingredient terms.
3. Normalizes and removes duplicate terms.
4. Constructs the Bloom filter.
5. Validates membership for the inserted terms.
6. Broadcasts the initialized filter for parallel processing.

The knowledge base and Bloom filter must represent the same snapshot during each classification run.

## 7. Ingredient Matching

Ingredient normalization reduces inconsistencies between product ingredient terms and knowledge base entries.

Normalization includes:

- Conversion to lowercase.
- Removal of unnecessary whitespace.
- Handling of language prefixes.
- Normalization of supported hyphen-separated terms.
- Deduplication of candidate terms.

The matching process follows:

```text
Ingredient Term
      |
      v
Normalization
      |
      v
Bloom Filter Check
      |
      +-- Negative --> Unresolved Ingredient
      |
      +-- Positive --> Exact Elasticsearch Lookup
                              |
                              +-- Match --> Ingredient Information
                              |
                              +-- No Match --> False Positive
```

Exact matching retrieves classifications, origins, verification flags, reasons, and evidence.

Ambiguous or unresolved ingredient matches are handled conservatively.

## 8. Product Classification

The product classifier aggregates ingredient-level results into a product-level status.

Supported classifications:

| Status | Meaning |
|---|---|
| HALAL | Known ingredients satisfy the configured classification rules |
| HARAM | At least one ingredient is classified as prohibited |
| MUSHBOOH | At least one ingredient has a doubtful classification |
| NEEDS_VERIFICATION | Ingredient information is insufficient or unresolved |

The classification priority is:

```text
HARAM
  >
MUSHBOOH
  >
NEEDS_VERIFICATION
  >
HALAL
```

The resulting document also includes:

- Flagged ingredients.
- Unknown ingredients.
- Classification reasons.
- Supporting evidence.
- Verification requirements.
- Exact lookup counts.
- Avoided lookup counts.
- Bloom filter false positive counts.
- Processing latency.
- Knowledge base version.

A product classification does not establish official halal certification.

## 9. Spark Structured Streaming

The classification application consumes cleaned products from Kafka and produces classified product events.

### Kafka Integration

| Topic | Role |
|---|---|
| products-clean | Classification input |
| products-classified-v4 | Final classification output |

### Processing Strategy

The application uses Spark micro-batch processing.

For each micro-batch:

1. Decode incoming Kafka product records.
2. Repartition the input for parallel processing.
3. Access the broadcast Bloom filter.
4. Initialize partition-local ingredient matching resources.
5. Classify products using membership checks and exact lookups.
6. Persist intermediate classification results when required.
7. Index classified products in Elasticsearch using bulk requests.
8. Publish classification events to Kafka.
9. Calculate and report batch metrics.
10. Release persisted batch data.

### Current Streaming Configuration

| Parameter | Value |
|---|---|
| Processing mode | Structured Streaming micro-batches |
| Spark execution | Local parallel execution |
| Processing partitions | 4 |
| Maximum offsets per trigger | 500 |
| Trigger interval | 5 seconds |
| Elasticsearch bulk group size | 200 |
| Checkpoint | checkpoints/classification-v4 |

The maximum offsets setting limits the number of input offsets processed per trigger.

The trigger interval is a scheduling target rather than a guarantee of batch completion within five seconds.

### Fault Tolerance

Spark checkpoints preserve streaming progress across application restarts.

Stable Elasticsearch document identifiers support idempotent indexing when product records are retried.

Kafka publication and Elasticsearch indexing are separate operations. The system does not provide an atomic exactly-once transaction across both sinks.

## 10. Repository Structure

```text
halallens-spark-bloom-filter/
├── config/
│   └── application.conf
├── data/
│   ├── halal_ingredients.json
│   ├── ingredient-reference.json
│   └── products.json
├── checkpoints/
├── output/
├── results/
│   └── evaluation/
├── scripts/
│   ├── analyze-benchmarks.py
│   ├── index-benchmark-results.py
│   └── migrate-products-to-v3.py
├── src/
│   ├── main/scala/classification/
│   │   ├── BloomFilterManager.scala
│   │   ├── BloomFilterBenchmark.scala
│   │   ├── ClassificationApp.scala
│   │   ├── DistributedClassificationEvaluation.scala
│   │   ├── ElasticsearchBenchmark.scala
│   │   ├── ElasticsearchClient.scala
│   │   ├── HashSetComparator.scala
│   │   ├── IngredientMatcher.scala
│   │   ├── IngredientNormalizer.scala
│   │   ├── KafkaEventCodec.scala
│   │   ├── KnowledgeBaseEvaluation.scala
│   │   ├── KnowledgeBaseLoader.scala
│   │   ├── KnowledgeBaseV3Evaluation.scala
│   │   ├── Models.scala
│   │   ├── ProductClassifier.scala
│   │   ├── ProductIndexer.scala
│   │   └── RealWorkloadBenchmark.scala
│   └── test/scala/classification/
├── tests/
│   └── expected-results.json
├── project/
│   └── build.properties
├── build.sbt
└── README.md
```

## 11. Main Implementation Components

| Component | Responsibility |
|---|---|
| BloomFilterManager | Filter construction and membership checking |
| HashSetComparator | Exact membership comparison |
| IngredientNormalizer | Ingredient term normalization |
| KnowledgeBaseLoader | Knowledge base retrieval and term preparation |
| ElasticsearchClient | Exact ingredient lookup |
| IngredientMatcher | Bloom-assisted ingredient matching |
| ProductClassifier | Product-level classification |
| ProductIndexer | Elasticsearch document indexing |
| KafkaEventCodec | Kafka event decoding and encoding |
| ClassificationApp | Spark streaming orchestration |
| Models | Product and ingredient data structures |

## 12. Experimental Methodology

The evaluation includes synthetic membership experiments, real workload experiments, knowledge base comparisons, and streaming integration experiments.

Three lookup strategies were evaluated:

| Strategy | Description |
|---|---|
| Elasticsearch-only | Execute an exact Elasticsearch lookup for every candidate |
| HashSet + Elasticsearch | Use exact in-memory membership before retrieving ingredient information |
| Bloom Filter + Elasticsearch | Use probabilistic membership before executing an exact lookup |

The experiments measure:

- False positives.
- False negatives.
- Memory requirements.
- Filter construction time.
- Lookup execution time.
- Throughput.
- Elasticsearch request reduction.
- Exact-result agreement.
- Knowledge base coverage.

Synthetic membership accuracy and exact-result agreement are different from product-level ground-truth classification accuracy.

## 13. Synthetic Benchmark

Synthetic experiments evaluated membership structures at different scales and target false positive rates.

### Tested Dataset Sizes

- 1,000 terms.
- 10,000 terms.
- 100,000 terms.
- 1,000,000 terms.

### Target False Positive Rates

- 0.1.
- 0.01.
- 0.001.

The benchmark uses reproducible generated membership workloads and repeated measurements.

### Representative Large-Scale Result

Configuration: 1,000,000 terms and target FPR of 1%.

| Metric | Bloom Filter | HashSet |
|---|---:|---:|
| Estimated JVM membership memory | 1,198,216 bytes | 86,737,208 bytes |
| Observed FPR | 1.032% | 0% |
| Observed false negatives | 0 | 0 |

The Bloom filter reduced estimated membership structure memory by approximately 98.62%.

HashSet provides exact membership and can be faster for in-memory lookup operations, but requires substantially more memory in the evaluated large-scale configuration.

These results represent synthetic membership workloads, not real product classification throughput.

## 14. Real Workload Benchmark

The real workload benchmark evaluated 100 Open Food Facts products containing 1,811 candidate ingredient lookups.

All strategies were evaluated using the same input workload.

| Metric | Elasticsearch-only | Bloom Filter | HashSet |
|---|---:|---:|---:|
| Elasticsearch requests | 1,811 | 531 | 521 |
| Avoided requests | 0 | 1,280 | 1,290 |
| Request reduction | 0% | 70.68% | 71.23% |
| Membership memory estimate | N/A | 1,496 bytes | 104,656 bytes |
| Observed false positives | N/A | 10 | 0 |
| Observed false negatives | N/A | 0 | 0 |
| Mean lookup time | 10,930.69 ms | 3,479.97 ms | 3,422.87 ms |

The Bloom filter reduced estimated membership memory by approximately 98.57% compared with HashSet.

Bloom-assisted lookup achieved approximately 3.14 times the mean lookup speed of Elasticsearch-only lookup in this experiment.

All evaluated strategies preserved exact ingredient result agreement.

The results are based on repeated local measurements and may be affected by caching, JVM warm-up, and network conditions.

## 15. Parallel Classification Evaluation

Spark parallel classification was evaluated using 100 real products and four processing partitions.

| Metric | Result |
|---|---:|
| Products | 100 |
| Partitions | 4 |
| Products per partition | 25 |
| Exact lookups | 531 |
| Avoided lookups | 1,280 |
| False positives | 10 |
| Product status agreement | 100% |
| Evaluation elapsed time | 2,462.32 ms |

The evaluation confirmed that parallel processing preserved classification results.

This experiment used local Spark execution and does not represent a controlled multi-node distributed scalability benchmark.

## 16. Knowledge Base Evolution

### V1 to V2 Evaluation

The same 100 real product inputs were evaluated using both knowledge base snapshots.

| Metric | V1 | V2 |
|---|---:|---:|
| Ingredient terms | 1,248 | 1,248 |
| Matched terms | 521 | 765 |
| Unresolved terms | 727 | 483 |
| Ingredient coverage | 41.75% | 61.30% |

Knowledge base enrichment increased ingredient coverage by approximately 19.55 percentage points.

### Real Streaming Evaluation

The V2 streaming evaluation processed 1,000 real product records.

| Metric | Result |
|---|---:|
| Products | 1,000 |
| Ingredient terms | 18,060 |
| Matched terms | 9,607 |
| Unresolved terms | 8,453 |
| Ingredient coverage | 53.19% |
| Candidate lookups | 25,961 |
| Exact lookups | 9,669 |
| Avoided lookups | 16,292 |
| Lookup reduction | 62.76% |
| Observed false positives | 62 |

### V3 Evaluation

Knowledge Base V3 was evaluated on 1,100 previously processed real products.

| Metric | Previous V1/V2 Results | V3 Results |
|---|---:|---:|
| Ingredient terms | 19,308 | 19,308 |
| Matched terms | 10,128 | 10,585 |
| Unresolved terms | 9,180 | 8,723 |
| Coverage | 52.45% | 54.82% |
| HALAL | 26 | 26 |
| HARAM | 17 | 26 |
| MUSHBOOH | 670 | 688 |
| NEEDS_VERIFICATION | 387 | 360 |

V3 resolved 457 additional ingredient terms and identified additional products containing ingredients classified as prohibited or doubtful.

Ingredient coverage measures matching against the knowledge base, not independently verified classification accuracy.

## 17. Bloom Filter Optimization

The target false positive probability was reduced from 1% to 0.1%.

Both configurations used Knowledge Base V3 and the same 1,100 real product inputs.

| Metric | Initial Configuration | Optimized Configuration |
|---|---:|---:|
| Target FPR | 0.01 | 0.001 |
| Bit-array size | 12,097 | 18,145 |
| Hash functions | 7 | 10 |
| Allocated bit storage | 1,520 bytes | 2,272 bytes |
| Candidate lookups | 27,772 | 27,772 |
| Exact lookups | 11,003 | 10,587 |
| Avoided lookups | 16,769 | 17,185 |
| False positives | 418 | 2 |
| Lookup reduction | 60.38% | 61.88% |

### Optimization Impact

- Observed false positives decreased by approximately 99.52%.
- Elasticsearch requests decreased by 416.
- Allocated bit storage increased by only 752 bytes.
- Evaluated product classification fields retained 100% agreement.

The optimized configuration was selected for the active streaming pipeline.

## 18. Streaming Performance Experiments

Two exploratory streaming experiments processed 5,000 additional real products each.

| Configuration | Experiment 1 | Experiment 2 |
|---|---:|---:|
| Products | 5,000 | 5,000 |
| Maximum offsets per trigger | 200 | 500 |
| Trigger interval | 10 seconds | 5 seconds |
| Processing partitions | 4 | 4 |
| Producer target rate | 50 products/s | 50 products/s |
| Approximate observed progress rate | 19.35 products/s | 23.60 products/s |

The second configuration achieved a higher observed progress rate and was selected for subsequent processing.

The measurements were obtained from pipeline progress snapshots using different product batches. They are exploratory observations, not a controlled throughput comparison.

## 19. Full Dataset Processing

The project uses a real Open Food Facts dataset containing 100,000 unique product records.

The complete dataset processing run includes:

- Kafka ingestion.
- Spark cleaning.
- Bloom-assisted ingredient matching.
- Exact Elasticsearch verification.
- Product classification.
- Classified Kafka event publication.
- Elasticsearch product storage.

Full dataset processing was completed on December 9, 2026.

Final dataset-level results are documented in the V4 evaluation section.

## 20. Resource Management and Recovery

The development environment uses a local workstation with limited available memory.

Concurrent execution of Kafka, Elasticsearch, cleaning, classification, and ingestion demonstrated end-to-end streaming integration.

For larger replay workloads, pipeline stages can also be executed sequentially:

```text
Stage 1: Producer → Kafka

Stage 2: Kafka → Spark Cleaning → Kafka

Stage 3: Kafka → Spark Classification → Elasticsearch + Kafka
```

This execution strategy reduces simultaneous JVM memory consumption while preserving the same Kafka-based data flow.

Sequential replay results must be distinguished from concurrent streaming performance measurements.

Kafka and Elasticsearch use persistent Docker volumes. Spark checkpoints retain the processing position across restarts.

Do not remove checkpoints or persistent volumes when resuming an interrupted processing run.

## 21. Running the Application

### Requirements

- Java 17.
- sbt.
- Running Kafka instance.
- Running Elasticsearch instance.
- Loaded Knowledge Base V4.
- Compatible Hadoop configuration when running Spark locally on Windows.

### Configuration

Application settings are maintained in:

```text
config/application.conf
```

Verify the configured Kafka addresses, Elasticsearch endpoint, knowledge base index, version identifier, and checkpoint location before running the application.

### Windows Environment Example

```powershell
$env:JAVA_HOME="YOUR_JAVA_17_DIRECTORY"

$env:HADOOP_HOME="YOUR_HADOOP_DIRECTORY"

$env:Path="$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:Path"

$env:JAVA_TOOL_OPTIONS="-Dhadoop.home.dir=$env:HADOOP_HOME -Djava.library.path=$env:HADOOP_HOME\bin"
```

Replace the example paths with the actual local installation directories.

### Start Classification

```powershell
sbt "runMain classification.ClassificationApp"
```

The application builds its Bloom filter, initializes Spark, and consumes cleaned product records.

Existing checkpoints are used when resuming the application.

### Run Tests

```powershell
sbt test
```

### Synthetic Benchmark Entry Point

```powershell
sbt "runMain classification.BloomFilterBenchmark"
```

### Additional Evaluation Entry Points

```text
classification.ElasticsearchBenchmark

classification.RealWorkloadBenchmark

classification.DistributedClassificationEvaluation

classification.KnowledgeBaseEvaluation

classification.KnowledgeBaseV3Evaluation
```

Evaluation applications may require specific configuration, input files, knowledge base versions, or previously generated outputs.

Review their input requirements before execution.

### Analyze Benchmark Results

The Python utility:

```text
scripts/analyze-benchmarks.py
```

generates benchmark analysis and visualization outputs from the recorded benchmark data.

## 22. Automated Testing

The test suite covers:

- Bloom filter insertion.
- Membership checking.
- False positive behavior.
- Ingredient normalization.
- Elasticsearch lookup integration.
- Knowledge base loading.
- Ingredient matching.
- Product classification rules.
- Kafka event serialization and deserialization.

Latest validated result:

```text
64 tests passed
0 tests failed
```

Automated tests and benchmark agreement validate implementation behavior. They do not constitute independent verification of halal rulings.

## 23. Reproducible Evaluation Results

Selected evaluation summaries are maintained under:

```text
results/evaluation/
```

| File | Description |
|---|---|
| benchmark-summary.json | Benchmark summary statistics |
| real-workload-benchmark.json | Real product lookup comparison |
| knowledge-base-comparison.json | V1 and V2 evaluation |
| knowledge-base-v3-comparison.json | V3 coverage and classification comparison |
| bloom-filter-optimization.json | False positive optimization results |
| streaming-v2-1000-summary.json | Evaluation of 1,000 streaming products |

Generated working outputs and local checkpoints are excluded from normal source control.

## 24. Limitations

- Bloom filters may return false positives.
- The filter cannot retrieve ingredient classifications without an exact lookup.
- Knowledge base coverage is incomplete.
- Some ingredients require origin or manufacturing information unavailable in product labels.
- Imported classifications and supporting evidence require independent review.
- Product classification agreement does not measure ground-truth halal accuracy.
- The application was evaluated using local Spark execution.
- Multi-node distributed scalability has not been established.
- Benchmark timings depend on hardware, caching, JVM warm-up, and data composition.
- Kafka and Elasticsearch writes are not transactionally atomic.
- Sequential execution differs from fully concurrent streaming execution.
- Previously published Kafka events are not automatically updated when historical Elasticsearch documents are migrated to a new knowledge base version.
- Full dataset integrity evaluation is complete. Downstream analytics require separate validation.

## 25. Data Attribution

Real product information is obtained from Open Food Facts.

Open Food Facts data is distributed under the Open Database License, with individual database contents subject to the Database Contents License.

Knowledge base source attribution and licensing information are documented in the `halallens-elasticsearch` repository.

## 26. Project Contributions

This component contributes:

- Probabilistic membership structure design and implementation.
- Bloom filter parameter selection and optimization.
- Exact membership comparison using HashSet.
- Elasticsearch-only baseline comparison.
- Ingredient normalization and matching.
- Versioned knowledge base integration.
- Product classification.
- Spark parallel processing and Structured Streaming.
- Elasticsearch product indexing.
- Kafka classification event generation.
- Automated tests.
- Synthetic and real workload evaluation.
- Performance analysis and streaming recovery.

Other pipeline components, including ingestion, cleaning, windowed analytics, batch analytics, dashboards, and the web application, are maintained in separate team repositories.

## 27. Academic Use

HalalLens is an academic project for Big Data Engineering and experimental ingredient analysis.

The system provides decision-support classifications based on available knowledge base information and does not replace official halal certification authorities.


## 28. Final Knowledge Base V4 Evaluation

The final knowledge base contains 3,480 ingredient records
and 6,042 unique normalized lookup terms.

### Bloom Filter Configuration

| Parameter | Value |
|---|---:|
| Inserted terms | 6,042 |
| Target FPR | 0.1% |
| Bit-array size | 86,870 bits |
| Hash functions | 10 |
| Set bits | 43,456 |
| Allocated bit storage | 10,864 bytes |

### Membership Validation

All known terms were tested together with one million
distinct synthetic non-member queries using random seed 42.

| Metric | Result |
|---|---:|
| True positives | 6,042 |
| True negatives | 998,984 |
| False positives | 1,016 |
| False negatives | 0 |
| Theoretical FPR | 0.0999976% |
| Observed FPR | 0.1016% |

The target false positive probability is an expected
probability rather than a strict workload-specific bound.

### Memory Comparison

| Structure | Estimated JVM memory |
|---|---:|
| Bloom Filter | 10,944 bytes |
| HashSet | 532,048 bytes |

Estimated membership memory reduction: 97.94%.

Memory estimates were obtained using Spark SizeEstimator.
They do not include the complete Spark runtime overhead.

## 29. Final Full Dataset Evaluation

The final replay classified 100,000 real Open Food Facts
products using the same Knowledge Base V4 snapshot.

All original products were represented in Elasticsearch.
No duplicate, missing, unexpected or test products
were detected during final validation.

### Ingredient Matching

| Metric | Result |
|---|---:|
| Total ingredient occurrences | 1,920,031 |
| Matched occurrences | 1,752,203 |
| Unknown occurrences | 167,828 |
| Matching coverage | 91.2591% |

### Lookup Efficiency

| Metric | Result |
|---|---:|
| Candidate lookups | 2,741,711 |
| Exact Elasticsearch lookups | 2,181,322 |
| Avoided lookups | 560,389 |
| Lookup reduction | 20.4394% |
| False positives | 211 |
| Real workload FPR | 0.037638% |
| Mean product processing time | 57.9693 ms |

Lookup reduction is measured against a theoretical baseline
that performs an exact lookup for every candidate.

Synthetic and real workload false positive rates describe
different query distributions.

Mean product processing time is not total streaming
wall-clock execution time.

### Product Classification

| Status | Products | Percentage |
|---|---:|---:|
| HALAL | 4,787 | 4.787% |
| HARAM | 4,224 | 4.224% |
| MUSHBOOH | 59,305 | 59.305% |
| NEEDS_VERIFICATION | 31,684 | 31.684% |

These results represent academic ingredient classifications,
not independently verified halal certifications.

## 30. Final Deployment Configuration

| Component | Value |
|---|---|
| Knowledge base index | knowledge-base-v4 |
| Product index | products-v4 |
| Input Kafka topic | products-clean |
| Output Kafka topic | products-classified-v4 |
| Classification checkpoint | checkpoints/classification-v4 |
| Spark partitions | 4 |
| Maximum offsets per trigger | 500 |
| Trigger interval | 5 seconds |

### Running the Final Version

First follow the V4 Quick Start instructions in the
halallens-elasticsearch repository.

Start Kafka and ensure that the required input and output
topics exist.

Configure Java 17 and the local Hadoop environment
as described in the previous installation section.

Run classification:

    sbt "runMain classification.ClassificationApp"

Run the final Bloom Filter membership evaluation:

    sbt "runMain classification.KnowledgeBaseV4Evaluation"

Run regression tests:

    sbt test

The existing regression suite passed all 64 tests using
its V1 integration fixtures. The separate V4 membership
evaluation validated the final knowledge base snapshot.

### Downstream Integration

Downstream analytics must consume products-classified-v4.
Use a separate analytics checkpoint when switching topics.

Dashboards and web queries must target products-v4
and knowledge-base-v4.

Historical indexes and topics remain available for
comparison and are not overwritten by the final replay.

## 31. Final Evaluation Artifacts

- results/evaluation/knowledge-base-v4-bloom-evaluation.json
- results/evaluation/v4-full-dataset-evaluation.json

Additional figures, validation results and Elasticsearch
shard experiments are available in the companion repository:

https://github.com/HalalLens-BigDataProject/halallens-elasticsearch

## 32. Limitations and AI Assistance

- Ingredient coverage does not measure ground-truth halal accuracy.
- Classification evidence requires independent specialist review.
- Taxonomy ancestors and labeling artifacts may influence results.
- Evaluation used local Spark execution, not a multi-node cluster.
- Kafka and Elasticsearch writes are not transactionally atomic.
- Fresh-machine deployment has not been fully validated.
- AI assistance was used in implementation, debugging,
  evaluation and documentation.
