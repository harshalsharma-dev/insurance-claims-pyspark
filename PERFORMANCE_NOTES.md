# Module 6 — Execution Internals & Performance Basics

## Part A — Performance Basics

### 1. Explain Plan Analysis

Datasets used:
- Cleaned insurance claims Parquet dataset.
- Cleaned customer Parquet dataset.

#### Pipeline 1 — Claims Filtering

- Operations: filter and select.
- No Exchange operation or shuffle.
- Predicate pushdown applied to claim_status.
- Column pruning reduces unnecessary column reads.
- Narrow transformations allow independent partition processing.

#### Pipeline 2 — Claims Aggregation

- Operations: groupBy, count, sum and average.
- One Exchange using hashpartitioning on claim_type.
- Partial aggregation occurs before the shuffle.
- Final aggregation combines partial results.
- Initial shuffle partition count: 200.

#### Pipeline 3 — Customer Exposure by City

- Operations: inner join and groupBy city.
- BroadcastHashJoin selected automatically by Spark.
- BuildLeft indicates that the claims side is broadcast.
- BroadcastExchange distributes the build-side dataset.
- One hash-partitioning shuffle is required for city-based aggregation.
- Column pruning is applied to both datasets.

### Key Learnings

- Narrow transformations do not require data redistribution.
- Wide aggregations introduce shuffle boundaries.
- Broadcast joins can avoid shuffling both join inputs.
- Partial aggregation reduces shuffle data volume.
- Predicate pushdown and column pruning improve data-reading efficiency.
- Excessive shuffle partitions may introduce unnecessary scheduling overhead.
- Adaptive Query Execution may coalesce shuffle partitions at runtime.

### 2. Caching Performance Comparison

The approved claims DataFrame was reused across three downstream operations: claim type aggregation, priority analysis and customer exposure analysis.

| Metric | Execution Time |
|---|---:|
| Without caching | 0.6839 s |
| Cache materialization | 0.3726 s |
| Cached execution | 0.4696 s |
| Total cached execution | 0.8422 s |
| Reuse speedup | 1.46x |

#### Observations

- InMemoryTableScan confirms that downstream operations read cached data.
- InMemoryRelation represents the cached DataFrame.
- The default DataFrame cache storage level uses memory and disk.
- Cached reuse reduced execution time by approximately 31%.
- Cache materialization increased the overall execution time for the current workload.
- Caching does not eliminate downstream aggregation shuffles.
- Cached resources were released using unpersist().

#### Design Decision

Caching is not recommended for a single analytics cycle on the current small dataset. It is more suitable for repeatedly reused DataFrames with expensive upstream transformations. Multiple benchmark runs are required for reliable performance conclusions.



### 3. Partitioning Strategy

Environment:
- Available parallelism: 8.
- Total cleaned claims: 1,955.
- Original partitions: 1.
- Default shuffle partitions: 200.

| Operation | Partitions | Additional Shuffle |
|---|---:|---|
| Original DataFrame | 1 | No |
| Repartition | 8 | Yes |
| Coalesce | 2 | No |

#### Observations

- Repartition distributed records evenly across eight partitions, with 244–245 records per partition.
- RoundRobinPartitioning confirmed that repartition introduced a shuffle.
- Coalesce reduced eight partitions to two without introducing an additional shuffle.
- The resulting partitions contained 978 and 977 records.
- All 1,955 records were preserved.
- All partitioning validations passed.

### 4. Shuffle Partition Performance

Adaptive Query Execution was temporarily disabled to isolate the impact of shuffle partition counts.

| Shuffle Partitions | Actual Partitions | Execution Time |
|---:|---:|---:|
| 2 | 2 | 0.1645 s |
| 8 | 8 | 0.1442 s |
| 200 | 200 | 0.7090 s |
| 500 | 500 | 1.2055 s |

#### Observations

- Eight partitions produced the fastest measured execution.
- Execution time improved by approximately 79.66% compared to the default configuration.
- The measured speedup was approximately 4.92x.
- Higher partition counts introduced unnecessary scheduling overhead.
- Aggregation results remained consistent across all configurations.
- Original Spark configurations were restored after benchmarking.
- All shuffle partition validations passed.

#### Design Decision

Eight shuffle partitions are a reasonable starting configuration for the current small insurance claims dataset and local execution environment.

Partition counts should be adjusted according to data volume, available resources, grouping cardinality and workload characteristics. AQE should generally remain enabled outside controlled experiments.

The benchmark results are indicative because each configuration was measured once.

### Part A — Conclusion

- Analyzed physical execution plans for three insurance analytics pipelines.
- Identified regular shuffles and broadcast exchanges.
- Verified predicate pushdown and column pruning.
- Compared cached and uncached execution performance.
- Verified cache materialization, reuse and resource cleanup.
- Implemented repartition and coalesce operations.
- Evaluated multiple shuffle partition configurations.
- Documented performance observations and design decisions.