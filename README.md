# Seismic Intelligence — Azure Data Factory & Databricks

A near-real-time, scheduled micro-batch data engineering solution that acquires USGS earthquake observations, preserves immutable raw snapshots, processes data using PySpark and Delta Lake, and delivers governed analytical facts, dimensions and hourly summaries.

This project evolved from an Azure Data Factory Mapping Data Flow implementation into a code-first lakehouse pipeline. ADF remains the ingestion and orchestration layer; Azure Databricks owns the transformations. The original implementation is retained for comparison, rather than replaced destructively.

**Implementation status:** development environment deployed and tested on Azure; successful recovery/replay and scheduled live execution demonstrated on 18 December 2026. Production is a design target, not a deployed environment. The legacy trigger association and final stopped status must be verified before release. This README describes the tested workspace configuration; it is not itself an export of that configuration.

## 1. Business problem and objectives

Earthquake feeds are continuously updated. The same earthquake can appear in overlapping feed windows, and its reported attributes or measurements may change after initial publication. Treating every observation as a new earthquake would overcount events, while discarding repeated event identifiers would lose valuable revision history.

The solution provides:

- Scheduled acquisition of public USGS GeoJSON data every 15 minutes when enabled.
- Immutable raw snapshots for auditability and deterministic replay.
- Explicit schema parsing and normalized source observations.
- Data quality validation, quarantine and useful analytical features.
- Incremental, replay-safe persistence of canonical event revisions.
- Historical event attributes using Slowly Changing Dimension Type 2 (SCD2).
- Separate historical and current facts, with a star-schema analytical layer.
- Operational monitoring, structured notebook results and task dependency management.

**Processing model:** scheduled batch ingestion, not continuous streaming. End-to-end freshness depends on upstream feed availability, trigger timing and processing duration. A 15-minute recurrence does not guarantee a 15-minute freshness SLA.

## 2. Architecture

```mermaid
flowchart TD
    T["ADF schedule: every 15 min"] --> A{"Acquire: LIVE?"}
    U["USGS GeoJSON feed"] --> I["ADF Copy activity"]
    A -->|Yes| I
    I --> R["ADLS Raw: immutable JSON"]
    A -->|Replay| R
    R --> J["ADF Databricks Job activity"]
    subgraph D["Databricks serverless job"]
      B["01 Raw to Bronze"] --> S["02 Bronze to Silver"]
      S --> G["03 Silver to Gold"]
    end
    J --> B
    B --> BD["Bronze Delta observations"]
    S --> SD["Silver Delta revisions"]
    S --> Q["Quarantine Delta"]
    G --> GD["Gold Delta: 7 dimensions, 2 facts, 1 aggregate"]
    BD -. registered .-> C["Unity Catalog"]
    SD -. registered .-> C
    GD -. registered .-> C
```

| Component | Responsibility |
| --- | --- |
| USGS earthquake feed | Public source of earthquake observations and subsequent revisions |
| Azure Data Factory | HTTP acquisition, raw file landing, parameters, conditional live/replay control, schedule and monitoring |
| ADLS Gen2 | Physical storage for Raw, Bronze, Silver, Gold and quarantine |
| Azure Databricks | Serverless Spark execution and notebook orchestration |
| PySpark | Distributed parsing, validation, feature engineering, deduplication and dimensional transformations |
| Delta Lake | Transactional table persistence, merges, commit history and versioned reads |
| Unity Catalog | Governed table names and access to external storage locations |
| Git | Version control of notebooks, infrastructure definitions, documentation and migration history |

### Storage layout

The development account is `stseismic`. Separate environment-specific containers isolate data layers. Raw follows a year-partitioned directory layout; this is a storage organization convention, not a claim that every Delta table is physically partitioned.

| Layer | Container | Relative path |
| --- | --- | --- |
| Raw | dev-raw | usgs/year=YYYY/&lt;ADF-run-id&gt;.json |
| Bronze | dev-bronze | pyspark/seismic_events_delta |
| Silver | dev-silver | pyspark/seismic_event_revisions_delta |
| Quarantine | dev-quarantine | pyspark/seismic_rejected_observations_delta |
| Gold | dev-gold | pyspark/gold_delta/&lt;table_name&gt; |

Previously acquired raw files under `usgs/` without a year directory remain replayable by exact path. New PySpark tables are kept under their own prefix to avoid modifying the legacy transformation outputs.

An ADLS URI follows this pattern: `abfss://<container>@<storage-account>.dfs.core.windows.net/<relative-path>`. The URI identifies storage; credentials are managed separately.

## 3. Orchestration

### Azure Data Factory configuration

Factory: `adf-seismic-dev`.

- Legacy ADF pipeline: `pl_seismic_end_to_end`.
- Current pipeline: `pl_seismic_pyspark_end_to_end`.
- Schedule: `tr_seismic_15min` (UTC, every 15 minutes).
- Linked services: `ls_usgs`, `ls_lake`, `ls_databricks_serverless`.

| Pipeline parameter | Type | Purpose |
| --- | --- | --- |
| env | String | Select environment-specific containers; dev in deployed test |
| feed | String | Relative USGS feed URI; use the validated value from the deployed ADF dataset/configuration |
| replay_file | String | LIVE for acquisition, or a specific existing raw path for replay |

The `Acquire` If Condition checks if replay_file equals LIVE. The true branch executes the Ingest Copy activity; the false branch skips acquisition. The following Databricks Job activity is connected using the success dependency on Acquire. This lets both live and replay runs reach the same transformation workflow.

Raw file naming and path parameters must match exactly between the copy sink and the Databricks job input:

```text
Container: @concat(pipeline().parameters.env,'-raw')
Folder:    @concat('usgs/year=',formatDateTime(pipeline().TriggerTime,'yyyy'))
File:      @concat(pipeline().RunId,'.json')
```

The Job activity `Run_Seismic_Transformation` points to the Databricks linked service and `job_seismic_etl_dev`. It forwards env and snapshot_path. The following expression represents the configured live/replay path logic; compare it with the exported pipeline before deployment:

```text
@if(
  equals(pipeline().parameters.replay_file,'LIVE'),
  concat('usgs/year=',formatDateTime(pipeline().TriggerTime,'yyyy'),
         '/',pipeline().RunId,'.json'),
  if(
    startsWith(pipeline().parameters.replay_file,'usgs/'),
    pipeline().parameters.replay_file,
    concat('usgs/',pipeline().parameters.replay_file)
  )
)
```

An ADF recovery run must still use the original landed snapshot. Verify its resolved snapshot_path against the actual file, rather than assuming that a new pipeline run ID identifies the previous file. The observed recovery run reused the original file.

### Databricks job

Workspace: `dbw-kora-dev-interview`. Job: `job_seismic_etl_dev`. All three tasks use serverless compute and success dependencies:

```text
raw_to_bronze   ->   bronze_to_silver   ->   silver_to_gold
```

| Job parameter | Development value |
| --- | --- |
| env | dev |
| catalog | dbw_kora_dev_interview |
| snapshot_path | Supplied by ADF |
| orchestrated | true |
| write_enabled | true |
| preview_enabled | false |
| run_scd_test | false |

Bronze publishes the snapshot identity and expected observation count via task values. Silver receives them through `{{tasks.raw_to_bronze.values.snapshot_id}}` and `{{tasks.raw_to_bronze.values.expected_observations}}`. Gold receives the committed Silver version through `{{tasks.bronze_to_silver.values.silver_version}}`. Confirm these names against the live job export and the deployed notebooks; earlier local notebook versions predate this orchestration wiring.

Use a single concurrent pipeline/job writer for this project. This is a required operating precaution because Silver and quarantine are updated separately and Gold refreshes multiple tables. Verify concurrency settings in both orchestrators.

## 4. Raw to Bronze

Notebook: `01_raw_to_bronze`.

**Grain:** one observation per immutable source snapshot and original feature array position.

1. Validate the parameterized environment and exact raw file path.
2. Parse GeoJSON using an explicit Spark schema.
3. Flatten the features array while preserving source position and structural information.
4. Retain the modeled source fields, including nested coordinates and identifiers, with snapshot lineage.
5. Derive a deterministic SHA-256 snapshot identifier and observation key.
6. Persist using an insert-only Delta MERGE; match using snapshot identity and feature position.
7. Read back the snapshot and reconcile the expected number of observations.

Bronze is append-only by design, not because Delta intrinsically prohibits updates. An identical immutable snapshot can be rerun without adding the same observations again. A different snapshot can contain overlapping event IDs and still produce new Bronze observations. That is intentional.

A snapshot identifier based on file identity assumes the raw file is immutable. Replacing the contents at the same path would violate that contract. Bronze uses explicit schemas; unmodeled schema changes require review rather than implicit automatic schema evolution.

Registered table: `dbw_kora_dev_interview.seismic_bronze.seismic_events`.

## 5. Bronze to Silver

Notebook: `02_bronze_to_silver`.

**Grain:** one canonical event revision per compound key `(event_id, update_ms)` across snapshots.

Silver reads only the requested Bronze snapshot, validates the upstream count and routes observations to accepted or rejected sets.

### Data quality

| Condition | Treatment |
| --- | --- |
| Missing event identifier | Reject |
| Invalid event/update timestamps or update prior to event | Reject |
| Structurally invalid or out-of-range coordinates | Reject |
| Negative felt count or invalid tsunami value | Reject |
| Non-finite magnitude | Reject |
| Missing magnitude | Accept as unknown, preserve NULL |
| Missing optional measurements | Preserve NULL |
| Missing categorical labels | Normalize to an unknown category |
| Repeated revision key | Deterministically deduplicate, not quarantine |

Negative magnitude or depth is not automatically invalid under the project's rules. Quarantine stores the rejected source observation and all applicable error reasons. A quarantine row is not equivalent to an entire event being invalid across all revisions.

The initial sample included two missing magnitude values; these were intentionally treated as unknown rather than as zero or rejected values. Zero quarantine records means no observations met the implemented rejection rules for that inspected batch, not that the source is universally error-free.

### Standardization and feature engineering

- Trim IDs and normalize categorical labels.
- Convert epoch milliseconds to timestamps in UTC.
- Create event calendar and hourly buckets.
- Map coordinates to a one-degree grid for coarse location analysis.
- Derive magnitude bands, depth categories, revision delay and reviewed/tsunami indicators.
- Preserve the original source measurements and lineage.

Depth categories and magnitude bands are project-defined analytical groupings. Revision delay measures source update time minus event time; it is not pipeline latency.

### Incremental merge

Overlapping feeds may report the same event and revision repeatedly. Spark window ranking selects one representative per revision key. The ranking uses source snapshot time, normalized payload hash, snapshot ID and feature position as deterministic tie-breakers.

Across batches:

- Insert unseen revision keys.
- Update an existing key only when the incoming representative has higher rank.
- Leave identical or lower-ranked representatives unchanged.
- Preserve distinct historical revisions.

The payload fingerprint is separate from the revision key and excludes ingestion metadata and derived features. The same ranking is used in the merge so out-of-order replay does not overwrite a higher-ranked observation.

Quarantine uses insert-only merge by observation identity. Silver and quarantine commits are individually atomic, not a shared transaction; recovery relies on replaying the same snapshot with unchanged rules.

Registered Silver table: `dbw_kora_dev_interview.seismic_silver.seismic_event_revisions`.

## 6. Silver to Gold

Notebook: `03_silver_to_gold`.

Gold reads the version of the canonical Silver table supplied by the previous task, verifies that the version is current, and builds the analytical model. For this small project, Gold is a deterministic full refresh, not an incremental SCD2 MERGE. The SCD2 history is reconstructed from Silver revisions on every successful build.

### Analytical model

| Table | Grain |
| --- | --- |
| dim_date | One UTC calendar date |
| dim_location | One normalized geographic grid |
| dim_network | One reporting network |
| dim_event_type | One event type |
| dim_event_status | One event status |
| dim_magnitude_type | One magnitude measurement method |
| dim_event | One historical tracked-attribute version per event |
| fact_event_revision | One canonical event revision |
| fact_event_current | One latest revision per earthquake event |
| agg_seismic_hourly | One UTC event-hour/location group from current events |

The seven dimensions, two facts and one aggregate are persisted at dedicated external Delta locations and registered under `dbw_kora_dev_interview.seismic_gold`.

Revision fact joins use natural-key lookups for the descriptive dimensions and a time-valid event dimension lookup. Left joins preserve source rows, and unresolved keys fail validation. The current fact is the correct default for counting unique events; revision fact intentionally counts multiple updates to one earthquake.

Hourly summaries derive from the current fact, not the revision fact. Missing numeric measurements remain unknown. Reported-magnitude counts distinguish missing measurements from valid event counts. Average magnitude is a descriptive arithmetic statistic, not total seismic energy.

### Slowly Changing Dimension Type 2

The persistent business entity is the earthquake event. Changes to its descriptive attributes are tracked: reporting network, event type, event status, magnitude type, place and grid. Changes to numeric measurements alone remain fact revisions; they do not require a new event dimension version.

SCD2 construction:

1. Sort each event's revisions by source update time.
2. Hash the tracked attributes.
3. Use LAG to detect changes and discard consecutive unchanged attribute states.
4. Use LEAD to determine the next version's start as the current version's exclusive end.
5. Assign stable surrogate keys and mark exactly one open/current version per event.

The interval is inclusive at valid_from_ms and exclusive at valid_to_ms, with NULL end representing the open version.

Illustrative isolated test:

| Source update time | Status |
| --- | --- |
| 1000 | automatic |
| 2000 | automatic |
| 3000 | reviewed |
| 4000 | reviewed |
| 5000 | automatic |

This produces three dimension versions: [1000,3000), [3000,5000), and [5000,open). Returning to a previous status creates a new version because the transition is a new historical period.

### Validation

- Unique non-null dimension keys and canonical revision keys.
- One current event version per business event.
- Non-overlapping, consecutive SCD2 intervals.
- Correct interval membership of revision fact records.
- Zero unresolved dimensional foreign keys.
- Source-to-fact measure preservation and reconciliation.
- One current fact record per distinct event.
- Hourly event counts sum to current fact row count.
- Read-back validation from committed Delta outputs.

Gold overwrites each dedicated table root independently. A failed partial refresh can temporarily expose inconsistent table versions; production would require a coordinated publish strategy or version manifest.

## 7. Security and environment management

The ADF Databricks linked service uses managed identity rather than a hardcoded access token. The development connection initially failed with error 9512 (user not authorized); the test succeeded after the ADF managed identity received Contributor on the Databricks workspace resource.

Contributor is broad Azure management-plane access. It is recorded as the development configuration that resolved the issue, not presented as the least-privilege production recommendation. Review workspace permissions, job run permissions and the Databricks run-as principal separately. In the tested run the job executed under the configured user identity, not necessarily the ADF calling identity.

Databricks accesses ADLS through configured Unity Catalog external locations and the storage access connector. Raw requires read access for transformation; Bronze, Silver, quarantine and Gold require the scoped write and catalog privileges appropriate to their operations. Do not share storage account keys, personal access tokens, client secrets, private user workspace paths or unredacted logs in the repository.

Only dev was provisioned and exercised. For prod:

- Provision separate storage locations/containers and a production catalog.
- Replace personal job run-as access with an approved workload identity.
- Parameterize workspace identifiers, job references, and storage configuration.
- Assign narrowly scoped permissions.
- Deploy and validate in an isolated environment before enabling the production schedule.

## 8. Testing and execution evidence

All times below are local times shown in ADF on 18 December 2026 (WAT). Values are observed run evidence, not performance guarantees.

| Scenario | Result | ADF duration | Databricks duration |
| --- | --- | --- | --- |
| Initial integrated run, 13:57 | Failed at Silver; acquisition and Bronze succeeded | 3m 11s | 2m 11s |
| Recovery, 14:20 | All three tasks succeeded | 3m 28s | 3m 03s |
| Scheduled live, 17:30 | All three tasks succeeded | 3m 39s | 3m 03s |

### Recovery and idempotency

Initial failure: a controlled Silver quality-test cell referenced `df_accepted` which was undefined in the unattended notebook path. The simulation was separated from the scheduled transformation into a dedicated test notebook. The actual quality rules remained in Silver.

The recovered Bronze notebook reported 1,957 source observations, 1,957 existing observations and zero new observations (Delta version 7). The original raw snapshot was reused; Bronze did not append it again.

Recovered Silver reported 1,957 accepted observations, zero rejects and zero within-batch duplicate candidates, with 1,540 inserted and 417 updated revision keys. These are batch results, not total Silver table size.

Recovered cumulative Gold evidence:

| Table | Rows |
| --- | ---: |
| dim_date | 13 |
| dim_location | 494 |
| dim_network | 15 |
| dim_event_type | 4 |
| dim_event_status | 2 |
| dim_magnitude_type | 9 |
| dim_event | 3,592 |
| fact_event_revision | 3,615 |
| fact_event_current | 3,524 |
| agg_seismic_hourly | 2,827 |

There were 68 closed historical event-dimension versions and 3,524 current versions. Revision fact contained 91 more rows than current fact. These figures describe different grains and should not be equated.

### Scheduled live execution

The 15-minute ADF trigger fired at 17:30. The PySpark pipeline completed successfully in 3m 39s; Databricks completed all tasks in 3m 03s. The Raw-to-Bronze task wrote 1,941 rows and took 49 seconds. Gold took 1m 41s. Query counters are engine metrics and do not by themselves establish the exact number of unique new events or the final Gold table counts.

The trigger was also associated with the legacy pipeline, which was cancelled. This is an orchestration configuration issue, not evidence of a PySpark failure. Stop the schedule, detach its legacy association and publish the corrected configuration before activating again. Cancellation does not roll back prior legacy writes.

**Evidence boundary:** the latest scheduled run screenshots confirm success and query activity. Detailed scheduled-batch Silver acceptance/rejection counts, exact new event counts and refreshed Gold cardinalities require its notebook output or committed-table checks. Do not reuse recovery metrics as if they are fresh scheduled-run results.

## 9. Monitoring and troubleshooting

### Operator checklist

1. Open ADF Monitor > Trigger runs and verify the trigger fired and targeted the intended pipeline.
2. Open Pipeline runs, inspect parameters and the Acquire/Ingest activity output. Distinguish live ingestion from replay.
3. Inspect the Databricks Job activity output and relevant job run. Open the first failed task if present.
4. Review notebook cell results and driver logs for input paths, snapshot ID, expected counts, actual writes and the structured status.
5. Inspect Delta table history and reconciliation queries. Green status alone does not prove all business metrics are correct.

Driver logs contain both application output and runtime diagnostics. Standard output includes prints, paths and runtime messages; standard error can contain informational traces as well as actual errors. An intentional `dbutils.notebook.exit(json.dumps(result))` can appear as a NotebookExit trace with a success result. Do not classify it as failure solely because it appears in stderr; verify the task state and payload.

GC messages describe JVM memory housekeeping. Occasional short young-generation pauses are not evidence of a job failure. Investigate excessive pauses or memory errors when supported by runtime metrics.

Rows read and written in the Databricks job UI aggregate query activity, including repeated scans and output writes across tables. They are not counts of unique earthquakes. For large query lists the displayed aggregation can be incomplete. Use structured notebook counters, direct table queries and Delta history for business reconciliation.

### Example SQL audits

Run with authorized development compute. Replace identifiers for another environment.

```sql
-- Audit Bronze operation history and locate the relevant MERGE.
DESCRIBE HISTORY dbw_kora_dev_interview.seismic_bronze.seismic_events;

-- Detect duplicate canonical revision keys; expect no rows.
SELECT event_id, update_ms, COUNT(*) AS copies
FROM dbw_kora_dev_interview.seismic_silver.seismic_event_revisions
GROUP BY event_id, update_ms
HAVING COUNT(*) > 1;

-- Compare historical revisions with the distinct earthquake population.
SELECT COUNT(*) AS revisions,
       COUNT(DISTINCT event_id) AS distinct_events
FROM dbw_kora_dev_interview.seismic_silver.seismic_event_revisions;

-- Count current events and measure missing magnitude coverage.
SELECT COUNT(*) AS current_events,
       COUNT(magnitude) AS known_magnitude,
       COUNT(*) - COUNT(magnitude) AS missing_magnitude
FROM dbw_kora_dev_interview.seismic_gold.fact_event_current;

-- Identify events that do not have exactly one current dimension version.
SELECT event_id
FROM dbw_kora_dev_interview.seismic_gold.dim_event
GROUP BY event_id
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1;

-- Reconcile hourly totals with the current-event fact count.
SELECT SUM(event_count) AS hourly_events
FROM dbw_kora_dev_interview.seismic_gold.agg_seismic_hourly;
```

### Common problems and fixes

| Symptom | Diagnosis and action |
| --- | --- |
| ADF linked service error 9512 | Check managed identity access, workspace and job permissions; retry connection |
| Cluster-version loading failed | Use the serverless option for the Databricks Job activity rather than configuring an unnecessary classic cluster |
| Wrong or missing raw file | Compare the sink folder/name and resolved snapshot_path; choose the exact existing file for replay |
| Silver NameError in simulation | Separate temporary synthetic test logic from transformation; keep dependencies and quality rules in operational code |
| Gold upstream failure | Correct the first unsuccessful upstream task before retrying downstream work |
| Replayed Bronze writes zero | Expected for an already ingested immutable snapshot; confirm notebook counters and table history |
| Schedule launches both pipelines | Stop schedule, detach legacy association, publish, confirm desired target |
| Red query insights on succeeded task | Inspect optimization advice separately from task failure; benchmark before changing a working pipeline |

## 10. Reproduce and operate

### Prerequisites

Azure subscription, ADF, ADLS Gen2 with hierarchical namespace, Databricks workspace with Unity Catalog and serverless job support, scoped managed identities/storage access, and Git. A local Python virtual environment is useful for deployment tooling, but the core notebooks run in Databricks rather than local Python. Azure and Databricks usage may incur charges.

### Deployment checklist

1. Provision or verify the dev containers and linked services.
2. Configure external locations and catalog/schema permissions.
3. Import the final exported notebooks into the Databricks workspace.
4. Configure the sequential job with job parameters and downstream task-value bindings.
5. Create or deploy the new ADF pipeline, validate source/sink path expressions and linked service.
6. Test with a known raw snapshot and writes disabled where appropriate; only enable writes after checking paths and schemas.
7. Run a controlled write-enabled live batch, inspect logs and validate table results.
8. Replay the same snapshot and inspect Bronze and Silver merge behaviour.
9. Enable the 15-minute trigger temporarily, verify the correct target and observe the scheduled run.
10. Stop the trigger and verify its state. Keep the legacy pipeline unassociated with the active schedule.

At a 15-minute cadence, a continuously enabled trigger can schedule 96 runs per day per associated pipeline. For a dev demonstration, keep it stopped outside testing. This avoids recurring job execution but does not eliminate storage or other Azure resource charges.

## 11. Repository and release approach

Keep the existing seismic-intelligence repository and Git history. The migration is an evolution of the same business use case. Suggested organization (adapt to actual existing tree; do not overwrite existing files blindly):

```text
.
├── README.md
├── adf/                       # Actual exported ADF definitions
├── databricks/
│   ├── notebooks/
│   │   ├── 01_raw_to_bronze.py
│   │   ├── 02_bronze_to_silver.py
│   │   └── 03_silver_to_gold.py
│   ├── tests/
│   │   └── 01_test_silver_data_quality.py
│   └── jobs/                  # Sanitized actual job definition
├── legacy/                    # Original Mapping Data Flow version (or retain existing layout)
├── docs/                      # Architecture, test evidence and operational notes
├── scripts/                   # Existing deployment tooling
└── .gitignore
```

Databricks source exports (.py) or .ipynb are both valid when consistently maintained. Preserve Markdown explanations and in-code comments. The exact final workspace exports must be captured because the earlier development notebooks were edited during integration.

If ADF is integrated with Git, use its collaboration branch and publishing workflow; do not manually overwrite generated publish artifacts. If the factory was edited in live mode, export/sync the deployed definitions first.

```bash
# Check the existing repository and its branch before changing files.
git status
git remote -v

# Create a migration branch from the appropriate current base branch.
git switch -c feature/pyspark-delta-migration

# After placing real exports and sanitizing configuration, review all changes.
git status
git diff --check

# Stage only reviewed migration files. Adjust paths to the real repository.
git add README.md adf/ databricks/ docs/
git diff --cached
git commit -m "Migrate seismic ETL to Databricks PySpark and Delta Lake"

# Publish the feature branch for review, not a direct overwrite of main.
git push -u origin feature/pyspark-delta-migration
```

Before committing, inspect notebook outputs, logs, screenshots, job and linked-service JSON for secrets, personal information and environment-specific identifiers; use parameter placeholders in shareable templates. Avoid committing real raw snapshots or generated Delta data unless intentionally curated and licensed.

## 12. Trade-offs and future improvements

- This is a development micro-project, not an enterprise streaming platform.
- Feed polling can miss intermediate source revisions between snapshots; observed history is not exhaustive USGS history.
- Full Gold rebuild is simple and deterministic at current scale but becomes expensive as history grows. Incremental affected-key and aggregate refresh is a future optimization.
- Transactions are per Delta table, not global across the entire pipeline.
- Schema evolution requires explicit contract changes and migration testing.
- Add durable batch audit tables, structured per-layer metrics, alerts, retry policies and coordinated publication.
- Verify writer concurrency, implement least privilege and workload identity, and validate a true separate production environment.
- Implement CI checks for notebook syntax, deterministic transformation tests and infrastructure definitions; automate deployment only after final live exports are reviewed.

## References

- [USGS earthquake GeoJSON feeds](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php)
- [Microsoft Learn — Databricks Job activity in ADF](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-job)
- [Microsoft Learn — ADF schedule triggers](https://learn.microsoft.com/en-us/azure/data-factory/how-to-create-schedule-trigger)
- [Microsoft Learn — DataOps in ADF](https://learn.microsoft.com/en-us/azure/data-factory/apply-dataops)
- [Microsoft Learn — Delta table history](https://learn.microsoft.com/en-us/azure/databricks/delta/history)

## Release checkpoint

The PySpark development path has demonstrated live acquisition, orchestration, recovery/replay and one scheduled end-to-end execution. Final release handoff still requires confirming the trigger is stopped and associated only with the new pipeline, exporting the final workspace notebooks and test notebook, collecting the actual pipeline/job definitions, sanitizing the files, and committing them to the existing repository. No production deployment or Git commit is claimed.
