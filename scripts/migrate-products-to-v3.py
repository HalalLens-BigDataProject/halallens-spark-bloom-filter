import json
from pathlib import Path
from collections import Counter
from urllib.request import Request, urlopen

BASE_URL = "http://127.0.0.1:9200"
INDEX = "products"

VERSION = "80d1e990c6f9a35c6ef58d4b375f61fab84a4e3097677d947ab7db7aee25850f"

path = Path(
    "output/evaluation/v3-optimized-evaluation-products.json"
)

products = json.loads(path.read_text(encoding="utf-8"))

def request(endpoint, body=None, content_type="application/json"):

    if isinstance(body, dict):
        body = json.dumps(body).encode("utf-8")

    req = Request(
        BASE_URL + endpoint,
        data=body,
        headers={"Content-Type": content_type},
        method="POST" if body is not None else "GET"
    )

    with urlopen(req, timeout=120) as response:
        return json.load(response)

assert len(products) == 1100

assert all(
    p["source"] == "dataset"
    and not p["is_test_data"]
    and p["knowledge_base_version"] == VERSION
    for p in products
)

documents = {
    "product-" + p["product_id"]: p
    for p in products
}

assert len(documents) == 1100

before = request("/products/_count")

assert before["count"] == 1100

existing = request(
    "/products/_search?seq_no_primary_term=true",
    {
        "size": 2000,
        "track_total_hits": True,
        "query": {"match_all": {}}
    }
)

assert not existing["timed_out"]
assert existing["_shards"]["failed"] == 0

hits = {
    hit["_id"]: hit
    for hit in existing["hits"]["hits"]
}

assert documents.keys() == hits.keys()

for doc_id, product in documents.items():

    old = hits[doc_id]["_source"]

    for field in [
        "product_id", "barcode", "ingredients",
        "additives", "source", "event_time"
    ]:
        assert old[field] == product[field], (doc_id, field)

print("Existing documents validated:", len(hits))

backup = Path("output/evaluation/pre-v3-index-backup.json")

if not backup.exists():
    backup.write_text(
        json.dumps(list(hits.values()), indent=2),
        encoding="utf-8"
    )

ids = list(documents)
updated = 0

for start in range(0, len(ids), 200):

    group = ids[start:start + 200]
    lines = []

    for doc_id in group:

        action = {
            "update": {
                "_index": INDEX,
                "_id": doc_id,
                "if_seq_no": hits[doc_id]["_seq_no"],
                "if_primary_term": hits[doc_id]["_primary_term"]
            }
        }

        lines.append(json.dumps(action))

        lines.append(json.dumps({
            "doc": documents[doc_id],
            "doc_as_upsert": False
        }))

    payload = ("\n".join(lines) + "\n").encode("utf-8")

    response = request(
        "/_bulk?refresh=wait_for",
        payload,
        "application/x-ndjson"
    )

    if response["errors"]:
        raise RuntimeError(json.dumps([
            item for item in response["items"]
            if item["update"]["status"] >= 300
        ], indent=2))

    assert len(response["items"]) == len(group)

    updated += len(group)

    print("Updated:", updated, "/", len(products))

after = request("/products/_count")

assert after["count"] == before["count"]

verification = request(
    "/products/_search",
    {
        "size": 0,
        "aggs": {
            "versions": {
                "terms": {
                    "field": "knowledge_base_version",
                    "size": 10
                }
            },
            "statuses": {
                "terms": {
                    "field": "halal_status",
                    "size": 10
                }
            }
        }
    }
)

versions = {
    b["key"]: b["doc_count"]
    for b in verification["aggregations"]["versions"]["buckets"]
}

statuses = {
    b["key"]: b["doc_count"]
    for b in verification["aggregations"]["statuses"]["buckets"]
}

assert versions == {VERSION: 1100}

assert statuses == dict(Counter(
    p["halal_status"] for p in products
))

print("\n=== FINAL MIGRATION RESULTS ===")
print("Products before:", before["count"])
print("Products after:", after["count"])
print("Knowledge base versions:", versions)
print("Classification distribution:", statuses)
print("All migration checks passed.")
print("Kafka topics unchanged.")
