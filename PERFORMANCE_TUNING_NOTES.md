# Module 7 — Performance Tuning

## Objective

Identify and resolve Spark performance bottlenecks in the Insurance Claims Analytics project using salting, broadcast joins, Spark configuration tuning and Spark UI analysis.

## 1. Dataset

- Claims: 1,000,000 records.
- Customers: 1,000 records.
- Claims storage format: Parquet.
- Claims dataset size: 8.9 MiB.
- Motor claims: 900,000 (90%).
- Health claims: 70,000 (7%).
- Property claims: 30,000 (3%).

Motor was deliberately introduced as the hot key to demonstrate data skew.

## 2. Data Skew and Salting

Initially, all eight partitions contained 125,000 records each. Repartitioning by claim_type caused partition 3 to receive 900,000 Motor claims, leaving five partitions empty.

### Implementation

- Identified the skewed key using claim type distribution.
- Diagnosed task duration differences using Spark UI.
- Applied eight salt buckets to Motor claims.
- Repartitioned records using claim_type and salt.
- Performed partial aggregation for salted keys.
- Combined partial results using claim_type.
- Validated that both aggregation results were identical.

### Performance Comparison

| Metric | Without Salting | With Salting |
|---|---:|---:|
| Execution time | 1.0307 s | 0.8598 s |
| Maximum partition records | 900,000 | 225,718 |
| Non-empty partitions | 3 | 6 |
| Empty partitions | 5 | 2 |
| Minimum task duration | 45 ms | 76 ms |
| Median task duration | 62 ms | ~200 ms |
| Maximum task duration | ~300 ms | ~200 ms |
| Maximum shuffle read per task | 5.1 MiB | 1.9 MiB |
| Aggregation accuracy | Passed | Passed |

### Findings

- Maximum partition size reduced by 74.92%.
- Execution time reduced by 16.58%.
- Observed speedup: 1.20x.
- Non-empty partition utilization increased from 37.5% to 75%.
- Spark UI confirmed improved workload distribution.
- Hash collisions can prevent perfectly balanced partitions.
- Salting introduces an additional aggregation and shuffle.

Spark UI evidence: Job 5, Stage 10 without salting; Job 7, Stage 14 with salting.

## 3. Broadcast Joins

Joined one million claims with 1,000 customer records using customer_id.

### Performance Comparison

| Strategy | Threshold | Physical Plan | Runtime |
|---|---|---|---:|
| Automatic broadcast | 10 MiB | BroadcastHashJoin | 0.6864 s |
| Broadcast disabled | -1 | SortMergeJoin | 1.5172 s |
| Forced broadcast | -1 with broadcast hint | BroadcastHashJoin | 0.3004 s |

### Findings

- Automatic broadcasting selected the small customer dataset.
- Disabling automatic broadcasting resulted in SortMergeJoin.
- An explicit broadcast hint successfully requested BroadcastHashJoin despite the disabled automatic threshold.
- Broadcast joins avoided repartitioning and sorting both datasets for the join.
- Observed forced broadcast speedup: 5.05x compared with SortMergeJoin.
- Observed runtime reduction: 80.20%.
- Customer CSV size: 36.5 KiB.
- Broadcast data structure size: 2.0 MiB.
- Final global aggregation still required a single-partition exchange.

### Business Validation

All three join strategies produced identical results:

- Total claims: 1,000,000.
- Claims with non-null customer names: 1,000,000.
- Total claim amount: 254,673,540,529.

Spark UI evidence: SQL execution IDs 3, 4 and 5.

## 4. Spark Configuration Tuning

### Local Environment

| Configuration | Value |
|---|---|
| Spark version | 3.5.6 |
| Java version | 11.0.33.1 |
| System RAM | 15 GiB |
| Logical CPU cores | 8 |
| Spark master | local[*] |
| Shuffle partitions | 8 |
| Salt buckets | 8 |
| Default broadcast threshold | 10 MiB |
| Adaptive Query Execution | Disabled for experiments |

AQE was disabled to make partition distribution and join strategy comparisons predictable.

### Executor Observations

- Active executor: driver.
- Available cores: 8.
- Completed tasks: 52.
- Failed tasks: 0.
- Storage memory used: 888.2 KiB.
- Storage memory capacity: 434.4 MiB.
- Total shuffle read and write: 8.8 MiB each.
- Garbage collection time: 0.2 seconds.

Local mode executes tasks within the driver JVM rather than separate distributed executor JVMs.

## 5. Proposed Production Configuration

Assumed workload: 100 GB of insurance claims processed on three worker nodes, each having eight vCPUs and 16 GiB RAM.

| Configuration | Proposed Value |
|---|---|
| spark.executor.instances | 3 |
| spark.executor.cores | 4 |
| spark.executor.memory | 8g |
| spark.executor.memoryOverhead | 2g |
| spark.driver.memory | 4g |
| spark.sql.shuffle.partitions | 200 |
| spark.sql.autoBroadcastJoinThreshold | 10485760 |
| spark.sql.adaptive.enabled | true |

### Configuration Justification

- Three executors provide distributed processing.
- Four cores per executor provide 12 concurrent task slots overall.
- Eight GiB heap memory provides working memory for joins and aggregations.
- Two GiB memory overhead accommodates additional non-heap requirements.
- Remaining worker resources are available for operating system and cluster services.
- The driver is assumed to run on a separate node.
- Shuffle partitions should be adjusted based on actual shuffle volume and task sizes.
- AQE helps optimize runtime partitioning and join strategies.

This is a proposed starting configuration, not a benchmarked production deployment.

## 6. Key Learning

### Why does one skewed key delay an entire stage?

All tasks must complete before a stage finishes. A partition containing disproportionately more records becomes a bottleneck even when other tasks finish quickly.

### What is the risk of setting the broadcast threshold too high?

Broadcasting large datasets increases memory consumption on the driver and executors, potentially causing garbage collection pressure, broadcast timeouts or out-of-memory errors.

### Why is salting useful?

Salting distributes a hot key across multiple partitions and reduces the workload concentrated in a single task.

### Why use broadcast joins?

Broadcast joins avoid expensive repartitioning and sorting when joining a large dataset with a sufficiently small reference dataset.

## 7. Implemented Scripts

- scripts/generate_skewed_dataset.py
- scripts/data_skew_salting.py
- scripts/broadcast_join_tuning.py

## Conclusion

Successfully demonstrated data skew, salting, broadcast join optimization, Spark UI performance diagnosis and configuration tuning.

All business result validations passed.

Performance measurements were obtained from single local executions and may be influenced by JVM warm-up, caching and execution order. Repeated benchmarking is required to establish consistent production performance improvements.