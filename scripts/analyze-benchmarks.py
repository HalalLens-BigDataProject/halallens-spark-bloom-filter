import csv
from pathlib import Path
from collections import defaultdict
from statistics import mean, median, stdev

import matplotlib.pyplot as plt


BASE = Path("output/benchmarks")
FIGURES = BASE / "figures"

FIGURES.mkdir(parents=True, exist_ok=True)


def read_csv(filename):

    with open(BASE / filename, encoding="utf-8") as file:

        return list(csv.DictReader(file))


def write_csv(filename, rows):

    with open(
        BASE / filename,
        "w",
        encoding="utf-8",
        newline=""
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0].keys())
        )

        writer.writeheader()
        writer.writerows(rows)


def save_figure(filename):

    plt.tight_layout()

    plt.savefig(
        FIGURES / filename,
        dpi=300,
        bbox_inches="tight"
    )

    plt.close()


bloom_rows = read_csv("bloom-filter-benchmark.csv")

es_rows = read_csv("elasticsearch-benchmark.csv")

assert len(bloom_rows) == 60
assert len(es_rows) == 15

assert all(
    float(row["false_negatives"]) == 0
    for row in bloom_rows
)

assert all(
    float(row["mismatches"]) == 0
    for row in es_rows
)


bloom_groups = defaultdict(list)

for row in bloom_rows:

    key = (
        int(float(row["dataset_size"])),
        float(row["target_fpr"])
    )

    bloom_groups[key].append(row)


bloom_summary = []

for (size, probability), rows in sorted(
    bloom_groups.items()
):

    assert len(rows) == 5

    bloom_times = [
        float(row["bloom_lookup_ms"])
        for row in rows
    ]

    hashset_times = [
        float(row["hashset_lookup_ms"])
        for row in rows
    ]

    bloom_summary.append({

        "dataset_size": size,

        "target_fpr": probability,

        "repetitions": len(rows),

        "query_count": int(float(
            rows[0]["query_count"]
        )),

        "actual_fpr": mean(
            float(r["actual_fpr"])
            for r in rows
        ),

        "false_negatives": sum(
            int(float(r["false_negatives"]))
            for r in rows
        ),

        "bloom_memory_bytes": int(float(
            rows[0]["bloom_estimated_memory_bytes"]
        )),

        "hashset_memory_bytes": int(float(
            rows[0]["hashset_estimated_memory_bytes"]
        )),

        "memory_reduction_percent": mean(
            float(r["memory_reduction_percent"])
            for r in rows
        ),

        "bloom_mean_build_ms": mean(
            float(r["bloom_build_ms"])
            for r in rows
        ),

        "hashset_mean_build_ms": mean(
            float(r["hashset_build_ms"])
            for r in rows
        ),

        "bloom_mean_lookup_ms": mean(
            bloom_times
        ),

        "hashset_mean_lookup_ms": mean(
            hashset_times
        ),

        "bloom_median_lookup_ms": median(
            bloom_times
        ),

        "hashset_median_lookup_ms": median(
            hashset_times
        ),

        "bloom_lookup_std_ms": stdev(
            bloom_times
        ),

        "hashset_lookup_std_ms": stdev(
            hashset_times
        )
    })


write_csv(
    "bloom-filter-summary.csv",
    bloom_summary
)


es_groups = defaultdict(list)

for row in es_rows:

    es_groups[row["approach"]].append(row)


es_summary = []

baseline_time = mean(
    float(row["elapsed_ms"])
    for row in es_groups["elasticsearch-only"]
)

for approach, rows in es_groups.items():

    assert len(rows) == 5

    times = [
        float(row["elapsed_ms"])
        for row in rows
    ]

    average_time = mean(times)

    es_summary.append({

        "approach": approach,

        "repetitions": len(rows),

        "mean_elapsed_ms": average_time,

        "median_elapsed_ms": median(times),

        "elapsed_std_ms": stdev(times),

        "mean_exact_lookups": mean(
            float(row["exact_lookups"])
            for row in rows
        ),

        "mean_avoided_lookups": mean(
            float(row["avoided_lookups"])
            for row in rows
        ),

        "lookup_reduction_percent": mean(
            float(row["lookup_reduction_percent"])
            for row in rows
        ),

        "latency_reduction_percent": (
            1 - average_time / baseline_time
        ) * 100,

        "membership_memory_bytes": int(
            rows[0]["membership_memory_bytes"]
        ),

        "reference_memory_bytes": int(
            rows[0]["reference_memory_bytes"]
        ),

        "mismatches": sum(
            int(row["mismatches"])
            for row in rows
        )
    })


write_csv(
    "elasticsearch-summary.csv",
    es_summary
)


selected = [
    row for row in bloom_summary
    if row["target_fpr"] == 0.01
]

sizes = [
    row["dataset_size"]
    for row in selected
]


# Figure 1: Memory Comparison

plt.figure(figsize=(9, 5))

plt.plot(
    sizes,
    [r["bloom_memory_bytes"] for r in selected],
    marker="o",
    label="Bloom Filter"
)

plt.plot(
    sizes,
    [r["hashset_memory_bytes"] for r in selected],
    marker="s",
    label="HashSet"
)

plt.xscale("log")
plt.yscale("log")
plt.xlabel("Number of Inserted Elements")
plt.ylabel("Estimated Memory (Bytes)")
plt.title("Memory Comparison at Target FPR = 1%")
plt.legend()
plt.grid(True, alpha=0.3)

save_figure("memory-comparison.png")


# Figure 2: Lookup Time

plt.figure(figsize=(9, 5))

plt.plot(
    sizes,
    [
        r["bloom_mean_lookup_ms"]
        / r["query_count"] * 1000
        for r in selected
    ],
    marker="o",
    label="Bloom Filter"
)

plt.plot(
    sizes,
    [
        r["hashset_mean_lookup_ms"]
        / r["query_count"] * 1000
        for r in selected
    ],
    marker="s",
    label="HashSet"
)

plt.xscale("log")
plt.xlabel("Number of Inserted Elements")
plt.ylabel("Mean Lookup Time (Microseconds per Query)")
plt.title("Membership Lookup Performance")
plt.legend()
plt.grid(True, alpha=0.3)

save_figure("lookup-time-comparison.png")


# Figure 3: False Positive Rates

plt.figure(figsize=(9, 5))

for probability in [0.1, 0.01, 0.001]:

    rows = [
        row for row in bloom_summary
        if row["target_fpr"] == probability
    ]

    plt.plot(
        [r["dataset_size"] for r in rows],
        [r["actual_fpr"] * 100 for r in rows],
        marker="o",
        label=f"Actual FPR, target {probability * 100}%"
    )

    plt.axhline(
        probability * 100,
        linestyle="--",
        alpha=0.4
    )

plt.xscale("log")
plt.yscale("log")
plt.xlabel("Number of Inserted Elements")
plt.ylabel("False Positive Rate (%)")
plt.title("Observed False Positive Rates")
plt.legend()
plt.grid(True, alpha=0.3)

save_figure("false-positive-rates.png")


# Figure 4: Construction Time

plt.figure(figsize=(9, 5))

plt.plot(
    sizes,
    [r["bloom_mean_build_ms"] for r in selected],
    marker="o",
    label="Bloom Filter"
)

plt.plot(
    sizes,
    [r["hashset_mean_build_ms"] for r in selected],
    marker="s",
    label="HashSet"
)

plt.xscale("log")
plt.yscale("log")
plt.xlabel("Number of Inserted Elements")
plt.ylabel("Mean Construction Time (ms)")
plt.title("Data Structure Construction Time")
plt.legend()
plt.grid(True, alpha=0.3)

save_figure("construction-time.png")


# Figure 5: Elasticsearch Requests

labels = [
    r["approach"]
    for r in es_summary
]

plt.figure(figsize=(9, 5))

plt.bar(
    labels,
    [
        r["mean_exact_lookups"]
        for r in es_summary
    ]
)

plt.ylabel("Mean Number of Exact Requests")
plt.title("Elasticsearch Request Comparison")
plt.xticks(rotation=15)

save_figure("elasticsearch-requests.png")


# Figure 6: Elasticsearch Latency

plt.figure(figsize=(9, 5))

plt.bar(
    labels,
    [
        r["mean_elapsed_ms"]
        for r in es_summary
    ],
    yerr=[
        r["elapsed_std_ms"]
        for r in es_summary
    ],
    capsize=4
)

plt.ylabel("Mean Execution Time (ms)")
plt.title("Elasticsearch Lookup Benchmark")
plt.xticks(rotation=15)

save_figure("elasticsearch-latency.png")


print("\nBenchmark analysis completed successfully.")

print(
    f"Bloom Filter experiments: {len(bloom_rows)}"
)

print(
    f"Elasticsearch experiments: {len(es_rows)}"
)

print(
    f"Bloom Filter summary groups: {len(bloom_summary)}"
)

print(
    f"Elasticsearch summary groups: {len(es_summary)}"
)

print(
    f"Figures saved to: {FIGURES.resolve()}"
)