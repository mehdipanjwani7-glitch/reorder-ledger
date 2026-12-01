# Impact hypothesis and pilot gates

No enterprise customer, revenue, validated willingness to pay, historical novelty, or production deployment is claimed.

## Who might need this

A platform team running long data-quality, feature-engineering, enrichment, or model-output jobs against Iceberg may lose useful completed work when maintenance rewrites its source files. The problem is relevant when jobs retain physical row references, lack an efficient permanent row-key join, and encounter sorted/reclustered rewrites often enough to matter. A buyer might be the data platform engineering lead responsible for pipeline latency and maintenance cost.

The infrastructure problem is documented externally: [AWS describes concurrent write/compaction failures and workload-specific retries](https://aws.amazon.com/blogs/big-data/manage-concurrent-write-conflicts-in-apache-iceberg-on-the-aws-glue-data-catalog/); [AWS Glue notes that repeatedly failing optimizers are suspended](https://docs.aws.amazon.com/glue/latest/dg/optimizer-notes.html). This supports the existence of operational friction, not a purchase commitment for this library.

Existing engines already solve many conflicts. [Databricks documents row-level concurrency, including important reorganization limitations](https://docs.databricks.com/aws/en/optimizations/isolation/row-level-concurrency). Stable row IDs, engine-native retries, smaller maintenance groups, isolated partitions, or avoiding hot-table maintenance may be cheaper than adding another component. This project must earn its integration cost in the buyer's actual workload.

The more recent [Redshift concurrency report, 13 October 2026](https://aws.amazon.com/blogs/big-data/resolving-concurrent-write-conflicts-for-apache-iceberg-tables-in-amazon-redshift/), materially narrows the opportunity: AWS reports that its initial append-resolution rollout reduced fleet conflict errors to nearly zero. Its documented file-level boundary still reruns changes to the same file, including overlapping compaction. That boundary is relevant to this experiment, but does not establish a large residual market. Do not turn historical failed-query percentages into addressable savings for this library. A pilot must first establish that sorted maintenance actually invalidates enough costly jobs in its current engine to justify capture.

## What must be measured

Use the buyer's own unsuccessful jobs and maintenance history. Count wasted scan/compute time, obsolete batches after layout-only changes, map construction/storage overhead, commit/revalidation latency, and retained-snapshot/map lifetime. Include jobs whose original computation is cheap enough that a retry wins. Preserve the engine's isolation/phantom rules and record all rejected real conflicts.

The commercial acceptance gate is positive TOTAL net benefit under representative concurrency and maintenance frequencies, with correctness agreed against the buyer's oracle. A fast isolated lookup or a GitHub star count is insufficient. No dollar saving should be calculated from synthetic local timings without measured infrastructure usage and actual contracted prices.

For result-column workers, the pilot must also test whether complete logical input projections can be extracted from the real query plans. Verified projection preservation can retain completed jobs across other output updates, but any new/deleted row or changed input may invalidate a global computation. The validation reads actual selected source row groups and replacement files; measure that cost rather than assuming it is free. Physical-order-dependent queries and untracked external inputs do not qualify.

## A possible paid scope

A design-partner pilot could integrate capture with one engine's sorted rewrite path, preserve one prepared mutation type, add read-only metrics first, and compare complete job costs. If the pilot succeeds, support and connector maintenance could become a service. An enterprise product would need version compatibility, distributed commit-state recovery, immutable-object verification, retention/GC coordination, and independent security/correctness review. Those are substantial remaining engineering work, not capabilities already shipped.

The repository's current local adapter and tests provide an executable starting point. No outreach has been sent and no design partner is confirmed.
