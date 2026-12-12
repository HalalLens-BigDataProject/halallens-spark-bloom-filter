# HalalLens — Spark Bloom Filter Classification

A probabilistic ingredient membership and product classification component of HalalLens, an academic Big Data Engineering and Information Retrieval project. The active release is V5.

## Objectives

- Reduce unnecessary Elasticsearch lookups using a Bloom filter.
- Process cleaned product events with Spark Structured Streaming.
- Verify possible ingredient matches against a versioned knowledge base.
- Classify products using reference ingredient information and conservative rules.
- Compare probabilistic and exact membership structures in terms of memory, false positives and lookup efficiency.
- Preserve reproducible evaluation results and support streaming recovery.

## Architecture

```text
Open Food Facts / scan requests
        |
Kafka ingestion and Spark cleaning (team components)
        |
products-clean-v5
        |
Spark classification
  Normalize -> Bloom membership -> Exact Elasticsearch lookup
        |                         (knowledge-base-v5)
  Product classification
        |---- products-v5 (Elasticsearch)
        |---- pipeline_metrics (Elasticsearch)
        |
products-classified-v5 (Kafka)
        |
Downstream analytics (team components)
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Scala 2.13 | Implementation |
| Apache Spark 3.4.4 | Parallel processing and Structured Streaming |
| Apache Kafka 3.9.1 | Event transport |
| Elasticsearch 9.6.0 | Active V5 knowledge base and product storage |
| Java 17, sbt | Runtime and build |
| Python | Benchmark analysis |
| Docker | Local infrastructure |

Earlier experiments used Elasticsearch 8.13.4.

## Bloom Filter Design

The Bloom filter checks membership, not halal status. A negative result skips the exact lookup for that candidate. A positive result indicates possible membership and must be verified against Elasticsearch. An unresolved candidate may require additional normalization candidates before the ingredient is declared unknown.

The implementation uses Java BitSet and MurmurHash3-based double hashing. Let `n` be the expected number of unique terms, `p` the target false positive probability, `m` the bit-array size and `k` the number of hash functions.

```text
m = ceil(-(n * ln(p)) / (ln(2)^2))
k = round((m / n) * ln(2))
P(FP) approximately (1 - exp(-k*n/m))^k
index(i) = floorMod(h1 + i*h2, m)
```

Insertion sets the calculated bit positions. Membership checks whether all positions are set. The filter is compact and can be broadcast to Spark workers. False positives are possible; ordinary Bloom filters do not retrieve values or support direct deletion. A filter must be rebuilt when its knowledge base changes.

## Knowledge Base Integration

| Snapshot | Ingredient records | Unique lookup terms |
|---|---:|---:|
| V1 | 773 | 1,179 |
| V2 | 795 | 1,210 |
| V3 | 847 | 1,262 |
| V4 | 3,480 | 6,042 |
| V5 | 3,595 | 6,185 |

Active V5 knowledge base version:

```text
924b161d88fbb7fa311a653a9463b259543144e31425e4598adb4fb8e2e8dec1
```

The filter includes all known canonical names, aliases and E-numbers, not only flagged ingredients. Initialization retrieves the knowledge base from Elasticsearch, normalizes and deduplicates terms, constructs the filter, validates inserted membership and broadcasts it. The reference snapshot must remain consistent throughout a classification run.

The target false positive probability is 0.001 (0.1%). It is a design target, not a strict upper bound for every workload. V5 memory estimates and observed false positive rates are reported below.

## Ingredient Matching and Product Classification

Normalization handles lowercase conversion, whitespace, supported language prefixes, hyphen-separated forms and candidate deduplication. Bloom-positive candidates are checked through exact Elasticsearch lookup to obtain classification, origin, verification flags, reasons and evidence. Bloom false positives do not constitute positive ingredient matches.

| Status | Interpretation under the current reference rules |
|---|---|
| HALAL | Known ingredients satisfy the configured rules |
| HARAM | At least one ingredient is classified as prohibited |
| MUSHBOOH | At least one ingredient has a doubtful classification |
| NEEDS_VERIFICATION | Information is insufficient or unresolved |

Configured priority: `HARAM > MUSHBOOH > NEEDS_VERIFICATION > HALAL`.

The product result includes classification reasons, flagged and unknown ingredients, evidence, verification flags, lookup counts, false positive counts, latency and knowledge base version. These statuses are academic reference classifications, not certified product judgments.

## Streaming Integration

| Component | Active V5 destination |
|---|---|
| Kafka input | `products-clean-v5` |
| Kafka output | `products-classified-v5` |
| Knowledge base | `knowledge-base-v5` |
| Classified product index | `products-v5` |
| Batch metrics index | `pipeline_metrics` |
| Bloom evaluation index | `bloom-evaluation` |
| Local Kafka endpoint | `127.0.0.1:9092` |
| Local Elasticsearch endpoint | `http://127.0.0.1:9201` |

Each micro-batch decodes Kafka events, repartitions the input, accesses the broadcast filter, creates partition-local matching resources, classifies products, indexes results using bulk requests, publishes classified Kafka events, writes metrics and releases persisted data.

Earlier tuning selected four partitions, a maximum of 500 offsets per trigger, a five-second trigger interval and a bulk group size of 200. Verify actual settings and the V5-specific checkpoint in `config/application.conf` and the application before starting a new run. A trigger interval is a scheduling target, not a completion guarantee.

The metrics writer publishes `micro_batch` documents to `pipeline_metrics`, including run and batch identifiers, product counts, candidate queries, exact and avoided lookups, false positives, elapsed time and derived rates. Its document ID is stable for the same run/batch. Metrics indexing is best-effort in the classification workflow; it is not evidence that every batch metric has been persisted.

Kafka publication and Elasticsearch indexing are separate operations, not an atomic exactly-once transaction. Stable Elasticsearch IDs support idempotent indexing. Spark checkpoints preserve streaming progress.

## Repository Structure

```text
config/application.conf
src/main/scala/classification/
src/test/scala/classification/
data/                       Reference and test inputs
results/evaluation/         Recorded experiment results
scripts/                    Benchmark analysis utilities
checkpoints/                Local streaming progress
output/                     Local generated outputs
build.sbt
project/build.properties
```

| Main component | Responsibility |
|---|---|
| `BloomFilterManager` | Filter construction and membership |
| `HashSetComparator` | Exact membership comparison |
| `IngredientNormalizer` | Term normalization |
| `KnowledgeBaseLoader` | Reference retrieval and term preparation |
| `ElasticsearchClient` | Exact ingredient lookup |
| `IngredientMatcher` | Bloom-assisted matching |
| `ProductClassifier` | Product status and evidence |
| `ProductIndexer` | Elasticsearch product writes |
| `KafkaEventCodec` | Kafka event serialization and decoding |
| `ClassificationApp` | Streaming orchestration |
| `PipelineMetricsWriter` | Micro-batch metric documents |
| `FullDatasetV5Audit` | Independent dataset-level exact audit |
| `Models` | Product and ingredient data structures |

## Running the Application

Requirements: Java 17, sbt, running Kafka, running Elasticsearch, loaded Knowledge Base V5, and compatible local Hadoop configuration on Windows when required.

First follow the V5 setup in the companion Elasticsearch repository. Ensure the active topics exist and cleaned events are available. Verify endpoint, index, topic and checkpoint settings in `config/application.conf` and application configuration. Use a separate V5 checkpoint for a new replay; do not delete a checkpoint or persistent volume to resume an existing run.

Windows environment example (replace paths with actual installations):

```powershell
$env:JAVA_HOME="YOUR_JAVA_17_DIRECTORY"
$env:HADOOP_HOME="YOUR_HADOOP_DIRECTORY"
$env:Path="$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:Path"
$env:JAVA_TOOL_OPTIONS="-Dhadoop.home.dir=$env:HADOOP_HOME -Djava.library.path=$env:HADOOP_HOME\bin"
```

Start classification from the repository root:

```powershell
sbt "runMain classification.ClassificationApp"
```

Tests and benchmark entry point:

```powershell
sbt test
sbt "runMain classification.BloomFilterBenchmark"
```

Other evaluation entry points include `ElasticsearchBenchmark`, `RealWorkloadBenchmark`, `DistributedClassificationEvaluation`, `KnowledgeBaseEvaluation`, and `KnowledgeBaseV3Evaluation` in the `classification` package. These may require historical snapshots or particular inputs. Review configuration before executing evaluations. The final V5 independent audit is implemented in `FullDatasetV5Audit.scala`; it requires the completed dataset and active V5 reference/index configuration.

## Final V5 Full Dataset Evaluation

The completed V5 replay and independent exact audit evaluated 100,000 real Open Food Facts products.

### Ingredient matching

| Metric | V4 | V5 |
|---|---:|---:|
| Total ingredient occurrences | 1,920,031 | 2,036,857 |
| Matched occurrences | 1,752,203 | 1,897,481 |
| Unknown occurrences | 167,828 | 139,376 |
| Coverage | 91.2591% | 93.1573% |

Occurrence totals differ across versions. Coverage is not a paired ground-truth accuracy metric.

### Lookup efficiency and membership validation

| Metric | V5 |
|---|---:|
| Candidate queries | 2,874,726 |
| Exact Elasticsearch lookups | 2,346,793 |
| Avoided lookups | 527,933 |
| Lookup reduction | 18.3646% |
| True positives | 2,346,409 |
| True negatives | 527,933 |
| False positives | 384 |
| False negatives | 0 |
| Observed workload FPR | 0.072684% |
| Exact-reference classification mismatches | 0 |
| HashSet versus exact-reference disagreements | 0 |
| Validation errors | 0 |

Lookup reduction = avoided lookups / candidate queries. FPR = FP / (FP + TN). Bloom-positive nonmembers still require exact verification. Zero observed false negatives applies to this evaluated workload.

The distinct-candidate analysis contains 85,819 unique candidate terms, 5,243 exact lookups, 80,576 avoided lookups and 81 false positives. The 93.89% unique-only reduction is a hypothetical distinct-term analysis, not the actual occurrence-level request reduction.

### Estimated membership memory

| Structure | Estimated memory |
|---|---:|
| Bloom filter | 11,200 bytes |
| HashSet | 593,824 bytes |

Estimated reduction: 98.11%. This compares membership structures, not total Spark runtime memory.

### Product classification

| Status | V4 | V5 | V5 percentage |
|---|---:|---:|---:|
| HALAL | 4,787 | 7,003 | 7.003% |
| HARAM | 4,224 | 4,222 | 4.222% |
| MUSHBOOH | 59,305 | 63,426 | 63.426% |
| NEEDS_VERIFICATION | 31,684 | 25,349 | 25.349% |

Exact audit agreement confirms implementation consistency with the current knowledge base, not religious correctness.

## Historical Benchmarks

Historical measurements are retained to demonstrate development and trade-offs. They are not V5 performance measurements.

### Synthetic membership benchmark

Tested sizes: 1,000, 10,000, 100,000 and 1,000,000 terms. Target FPRs: 10%, 1% and 0.1%.

Representative experiment (one million terms, 1% target):

| Metric | Bloom filter | HashSet |
|---|---:|---:|
| Estimated JVM memory | 1,198,216 bytes | 86,737,208 bytes |
| Observed FPR | 1.032% | 0% |
| Observed false negatives | 0 | 0 |

Estimated memory reduction was 98.62%. HashSet provides exact membership and can be faster for in-memory checks, at higher memory cost.

### Real workload benchmark (100 products)

| Metric | Elasticsearch-only | Bloom | HashSet |
|---|---:|---:|---:|
| Exact requests | 1,811 | 531 | 521 |
| Avoided requests | 0 | 1,280 | 1,290 |
| Request reduction | 0% | 70.68% | 71.23% |
| Estimated membership memory | N/A | 1,496 B | 104,656 B |
| False positives | N/A | 10 | 0 |
| Mean lookup time (ms) | 10,930.69 | 3,479.97 | 3,422.87 |

All strategies preserved exact ingredient result agreement. Bloom-assisted lookup was approximately 3.14 times as fast as Elasticsearch-only lookup in this local experiment. A separate four-partition evaluation of 100 products reported 100% status agreement and 2,462.32 ms elapsed time.

### Knowledge base enrichment

| Experiment | Coverage |
|---|---:|
| V1, 100 products | 41.75% |
| V2, same 100 products | 61.30% |
| V2, 1,000 streaming products | 53.19% |
| Previous snapshots, 1,100 products | 52.45% |
| V3, same 1,100 products | 54.82% |

### Bloom filter optimization (V3, 1,100 products)

| Metric | Initial | Optimized |
|---|---:|---:|
| Target FPR | 1% | 0.1% |
| Bit-array size | 12,097 | 18,145 |
| Hash functions | 7 | 10 |
| Allocated bit storage | 1,520 B | 2,272 B |
| Candidate lookups | 27,772 | 27,772 |
| Exact lookups | 11,003 | 10,587 |
| Avoided lookups | 16,769 | 17,185 |
| False positives | 418 | 2 |
| Lookup reduction | 60.38% | 61.88% |

Observed false positives decreased by approximately 99.52% while evaluated classification fields retained agreement.

### V4 membership and dataset evaluation

V4 used 6,042 terms, 86,870 bits, ten hash functions and 10,864 bytes of allocated bit storage. A one-million synthetic nonmember experiment produced 1,016 false positives (0.1016%) and zero false negatives. V4 full-dataset lookup reduction was 20.4394%, with 211 workload false positives and a 0.037638% workload FPR. Estimated membership memory was 10,944 bytes for Bloom and 532,048 bytes for HashSet.

### Exploratory streaming tuning

Two runs of 5,000 products used four partitions and a producer target of 50 products/s. Changing from 200 offsets and a ten-second trigger to 500 offsets and a five-second trigger corresponded to approximate observed progress rates of 19.35 and 23.60 products/s. Different input batches and local conditions prevent a controlled throughput comparison.

## Testing and Evaluation Artifacts

The latest recorded regression suite passed 77 tests using the existing reference fixture (773 knowledge base records). It is distinct from the independent V5 full-dataset audit of the active 3,595-record reference.

Tests cover filter membership, normalization, knowledge base loading, exact lookup, matching, classification rules and Kafka event handling.

Selected results under `results/evaluation/`:

- `v5-full-dataset-exact-audit.json` — final independent V5 audit.
- `knowledge-base-v4-bloom-evaluation.json` and `v4-full-dataset-evaluation.json` — historical V4 results.
- `benchmark-summary.json`, `real-workload-benchmark.json` — membership/lookup benchmarks.
- `knowledge-base-comparison.json`, `knowledge-base-v3-comparison.json`, `bloom-filter-optimization.json`, `streaming-v2-1000-summary.json` — earlier experiments.

Additional V5 validation results, product exports and shard experiments are documented in the companion Elasticsearch repository. Do not treat historical results as new test executions.

## Downstream Integration and Recovery

Windowed analytics consumes `products-classified-v5` using its own checkpoint. The exact Kafka JSON field names and types are defined in `KafkaEventCodec.scala`; do not assume they are identical to Elasticsearch fields. Batch analytics, dashboards and the web application use the appropriate V5 indexes and evaluation outputs. These components are maintained by other team members and need separate validation.

Local Kafka and Elasticsearch use persistent Docker volumes. Sequential Kafka-backed replay is supported to reduce concurrent JVM memory demands. This execution strategy is not equivalent to concurrent throughput measurement. A Git clone does not contain the populated Kafka topics or Elasticsearch volumes; a separate deployment needs a replay or validated transfer of the relevant data.

## Data Attribution

Product information comes from Open Food Facts under the Open Database License, with individual contents subject to the Database Contents License. Knowledge base attribution and licensing are maintained in the companion repository.

## Limitations and Future Work

HalalLens is an academic decision-support prototype, not an official halal certification system or a source of definitive religious rulings. Its reference classifications may be incomplete or inaccurate. The current knowledge base cannot cover every ingredient, derivative, origin, manufacturing process or real-world circumstance. Product labels may omit information required for a reliable religious assessment.

Observed membership accuracy, matching coverage, and agreement with exact Elasticsearch lookup measure technical behavior against the current reference snapshot. They do not establish ground-truth religious accuracy, and a HALAL label does not guarantee certification. Unknown or uncertain ingredients require additional verification.

Future work may expand and regularly update the knowledge base, improve multilingual normalization and source evidence, involve qualified Islamic scholars and food science specialists, incorporate reliable manufacturing and certification information, and establish independently reviewed classification benchmarks.

Technical limitations include workload-dependent false positives, estimated rather than total runtime memory, local single-node execution, hardware-dependent timings, non-atomic Kafka/Elasticsearch writes, and incomplete fresh-machine and multi-node validation. Downstream analytics and dashboards require separate validation.

## Project Responsibilities

This component implements probabilistic membership, exact matching, product classification, Spark streaming, Elasticsearch product indexing, classified Kafka events, metrics and evaluation. Kafka ingestion, cleaning, windowed streaming, batch analytics, dashboards and the web application are separate team responsibilities.

Companion repository: https://github.com/HalalLens-BigDataProject/halallens-elasticsearch
