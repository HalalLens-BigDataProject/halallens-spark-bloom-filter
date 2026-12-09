import json
import hashlib
from pathlib import Path
from datetime import datetime, timezone
from urllib.request import Request, urlopen

BASE_URL = "http://127.0.0.1:9200"

INDEX = "bloom-evaluation"

KB_VERSION = (
    "3702f8c7e0f682ba50959d1c692e3ffae7"
    "cdfa85939339126890c95a1fd26c40"
)

path = Path(
    "output/evaluation/real-workload-benchmark.json"
)

raw = path.read_bytes()

results = json.loads(raw)

assert len(results) == 9

experiment_id = (
    "real-workload-" +
    hashlib.sha256(raw).hexdigest()[:16]
)

evaluated_at = datetime.now(
    timezone.utc
).isoformat()

documents = []

for result in results:

    strategy = result["strategy"]
    repetition = result["repetition"]

    assert result["incorrect_exact_results"] == 0

    document = {
        "run_id": (
            experiment_id + "-" +
            strategy + "-" + str(repetition)
        ),
        "experiment_id": experiment_id,
        "evaluation_type": "real-workload",
        "knowledge_base_version": KB_VERSION,
        "strategy": strategy,
        "dataset_size": result["dataset_size"],
        "known_terms_count": result["known_terms_count"],
        "query_count": result["query_count"],
        "memory_bytes": result["memory_bytes"],
        "elasticsearch_requests": result["elasticsearch_requests"],
        "avoided_requests": result["avoided_requests"],
        "build_time_ms": result["build_time_ms"],
        "lookup_time_ms": result["lookup_time_ms"],
        "total_time_ms": result["total_time_ms"],
        "average_latency_ms": result["average_latency_ms"],
        "throughput_per_second": result["throughput_per_second"],
        "request_reduction_rate": result["request_reduction_rate"],
        "repetition": repetition,
        "accuracy": 1.0,
        "is_test_data": False,
        "evaluated_at": evaluated_at
    }

    if strategy != "elasticsearch-only":

        for field in [
            "true_positives",
            "true_negatives",
            "false_positives",
            "false_negatives",
            "observed_false_positive_rate",
            "false_negative_rate"
        ]:
            document[field] = result[field]

    if strategy == "bloom-elasticsearch":

        document.update({
            "bit_size": 11301,
            "hash_functions": 7,
            "target_false_positive_rate": 0.01,
            "fill_ratio": 0.516149
        })

    documents.append(document)

lines = []

for document in documents:

    lines.append(json.dumps({
        "index": {
            "_index": INDEX,
            "_id": document["run_id"]
        }
    }))

    lines.append(json.dumps(document))

body = "\n".join(lines) + "\n"

request = Request(
    BASE_URL + "/_bulk?refresh=wait_for",
    data=body.encode("utf-8"),
    method="POST",
    headers={
        "Content-Type": "application/x-ndjson"
    }
)

with urlopen(request) as response:
    result = json.load(response)

if result["errors"]:
    raise RuntimeError(
        json.dumps(result, indent=2)
    )

assert len(result["items"]) == 9

print("Experiment:", experiment_id)
print("Successfully indexed:", len(documents))
print("Index:", INDEX)
