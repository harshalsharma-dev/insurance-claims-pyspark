# Module 6 — Part B: Spark Internals

## 1. Catalyst Optimizer

Analyzed all four query plan phases using explain(True):

- Parsed Logical Plan: Represents the requested query operations.
- Analyzed Logical Plan: Resolves column references and data types.
- Optimized Logical Plan: Applies logical optimization rules.
- Physical Plan: Determines execution operators and strategies.

### Verified Optimizations

- Constant folding: Converted 20000 + 30000 into 50000.
- Predicate pushdown: Pushed claim status and claim amount filters into the Parquet reader.
- Column pruning: Reduced required source columns from 10 to 4.
- Filter combination: Combined multiple filter conditions.
- Removed unnecessary intermediate projections.

## 2. Tungsten Execution Engine

Verified execution optimization using explain(mode="codegen").

| Configuration | Result |
|---|---|
| Whole-stage code generation | Enabled |
| Off-heap memory | Disabled |
| WholeStageCodegen subtrees | 1 |
| Maximum method code size | 488 bytes |

Project, Filter and ColumnarToRow operators were combined into one code generation subtree for the Catalyst demonstration pipeline.

Off-heap memory is optional and is not required for whole-stage code generation.

## 3. Spark Execution Model

Studied the relationship between DAG, jobs, stages and tasks.

- DAG represents execution dependencies.
- Actions trigger jobs.
- Shuffle dependencies introduce stage boundaries.
- Each task processes one partition.

## 4. Narrow vs Wide Transformations

AQE was temporarily disabled and shuffle partitions were configured to 8 for a controlled comparison.

| Metric | Narrow Pipeline | Wide Pipeline |
|---|---:|---:|
| Jobs | 1 | 1 |
| Stages | 1 | 2 |
| Tasks | 1 | 9 |
| Shuffles | 0 | 1 |
| Duration | 47 ms | 0.3 s |

The narrow pipeline uses filter and select operations without a shuffle.

The wide pipeline uses groupBy and aggregation, introducing a shuffle boundary.

## 5. Spark UI Verification

Verified four completed jobs, five completed stages and twelve successful tasks.

### Wide Claims Aggregation — Job 3

| Metric | Stage 3 | Stage 4 |
|---|---:|---:|
| Tasks | 1/1 | 8/8 |
| Duration | 0.1 s | 0.1 s |
| Input | 29.1 KiB | — |
| Shuffle write | 234 B | — |
| Shuffle read | — | 234 B |

Stage 3 performs scanning, filtering and partial aggregation.

Stage 4 reads shuffled data and performs final aggregation.

The Exchange operator creates the stage boundary. Whole-stage code generation is visible in both stages.

All observed stage and task counts matched the expected execution model.

## 6. Design Decisions

- Prefer built-in Spark functions to benefit from Catalyst and code generation.
- Use Parquet to benefit from predicate pushdown and column pruning.
- Avoid unnecessary wide transformations and shuffles.
- Configure shuffle partitions according to workload and available resources.
- Use Spark UI and explain plans to diagnose performance issues.
- Keep AQE enabled outside controlled execution experiments.

## Conclusion

Successfully analyzed Catalyst optimization, Tungsten execution, DAG visualization, jobs, stages, tasks and narrow versus wide transformations using the Insurance Claims Analytics project.