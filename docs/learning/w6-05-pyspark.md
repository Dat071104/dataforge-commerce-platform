# W6-05 — PySpark and distributed data processing

## Resources
- [PySpark Tutorial — freeCodeCamp](https://www.freecodecamp.org/news/use-pyspark-for-data-processing-and-machine-learning/) — accessed 2026-12-01. This note does not describe individual course-video sections.
- [PySpark Full Course: From Zero to Pro](https://www.youtube.com/watch?v=94w6hPk7nkM) — accessed 2026-12-01; video-specific content is not summarized.
- [Apache Spark documentation](https://spark.apache.org/documentation) — official documentation index, accessed 2026-12-01.

Completion: not confirmed by the owner

## What this week asks
Understand how a Spark job expresses transformations over distributed data, why partitioning affects work, and how to check results independently. A local PySpark lab is useful for these concepts; it is not evidence of a managed Spark deployment.

## Concept → DataForge map
| Concept | DataForge path | How it connects |
|---|---|---|
| Local Spark job structure | `labs/spark_nyc_taxi/job.py`, `labs/spark_nyc_taxi/spark_session.py` | Separates job wiring from Spark session setup. |
| Transformation and quality checks | `labs/spark_nyc_taxi/transforms.py`, `labs/spark_nyc_taxi/quality.py` | Keeps transformations and validation inspectable. |
| Independent local oracle | `labs/spark_nyc_taxi/oracle.py`, `labs/spark_nyc_taxi/tests/test_source_oracle.py` | Provides a comparison path for data semantics. |
| Bounded execution guidance | `labs/spark_nyc_taxi/README.md` | Documents the lab boundary and how to run it. |

## Exercises on DataForge
Run these from the repository root in PowerShell. These commands do not build or pull a container image.
```powershell
.\.venv\Scripts\python.exe -m pytest labs/spark_nyc_taxi/tests/test_source_oracle.py -q
.\.venv\Scripts\python.exe -m compileall -q labs/spark_nyc_taxi
rg -n "Spark|Parquet|partition" labs/spark_nyc_taxi/README.md
```
Expected results: the source-oracle tests pass, compileall exits cleanly, and the lab README returns its execution and storage notes. Do not infer managed-cluster behavior from a local run.

## Explain-back
1. Why can a Spark transformation produce the right rows but an inefficient plan?
2. What does a partition represent in this lab?
3. Why compare a distributed result with an independent oracle?
4. What does a successful local test say, and what does it not say?
5. Why should the environment be bounded before starting a large job?

## Where DataForge goes deeper
M6 adds performance and unit-cost analysis. M7 uses streaming state and late-data concepts; those require separate tests from a batch Spark job.
