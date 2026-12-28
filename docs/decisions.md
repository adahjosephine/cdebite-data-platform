## DEC-001: Couriers load strategy

### Context
The `couriers` table (Supabase PostgreSQL) has no `updated_at` column, so changed
rows cannot be identified with a timestamp. Couriers is a dimension table: it
describes who the courier is (name, phone, registered city, registered vehicle).
It grows with the number of couriers, not with order activity. 150 distinct
couriers worked shifts in October 2026 (counted from `courier_shifts_incentives`;
table row count to be confirmed with `SELECT COUNT(*) FROM couriers`).

### The question
Do we need the history of courier attributes (city, vehicle_type)?

No. The attributes that explain delivery delays (city and vehicle actually used)
are recorded per shift in `courier_shifts_incentives`, so history lives in the
shift data, not in the courier record. For a delivery's city we use
`restaurants.city`, because the delivery starts there (see DEC-002).

### Options considered
| Option | Why not chosen |
|---|---|
| **A. Full reload each run** | **Chosen** |
| B. Full snapshot + change detection (Type 2 Slowly Changing Dimension, dbt snapshot `check` strategy) | Keeps history we do not need; extra build and test effort |
| C. Load only new couriers by `created_at` | Silently misses edits to existing couriers; hidden data loss |
| D. Change Data Capture (PostgreSQL logical replication) | Needs database settings and replication rights we do not have (read-only credentials), always-on infrastructure (e.g. Debezium + Kafka or AWS Database Migration Service), and risks filling the production database's disk if the reader stops |

### Decision
Full reload of `couriers` on every run, replacing the previous copy in the
warehouse. Each raw extract is still landed in S3 with load metadata
(`_loaded_at`, `_source_system`).

### Trade-offs accepted
- No record of past courier attributes in the courier table itself.
- Revisit if the business later needs registered-vehicle history.

### Principles applied (Fundamentals of Data Engineering, ch. 3)
- **Embrace FinOps:** the table is tiny, so reloading costs almost nothing (see cost note).
- **Make reversible decisions:** raw daily extracts stay in S3, so history can be rebuilt later if needed.
- **Plan for failure:** a full reload is idempotent, so an Airflow retry cannot create duplicates.

### Observed
No courier changed city or vehicle across 3,472 October shifts.


## 4.2 Source analysis: restaurant_commission_contracts (Google Sheet)

### Why this source matters
The profitability problem asks what CDEBite keeps from each order. Commission
(a percentage of the food subtotal, taken from the restaurant) is CDEBite's
main income per order. This sheet is the only source of commission rates.

### Grain
One row represents **one contract version for one restaurant**, valid between
`effective_from` and `effective_to`. Key: `contract_id`.
`2099-12-31` in `effective_to` means "still in force".
This is already a Type 2 Slowly Changing Dimension: history is kept as rows
with validity dates.

### Observed
- 240 rows = 120 restaurants × 2 contracts each.
- Every restaurant: first contract 1 Sept to 16 Oct 2026 with a €150 onboarding
  fee; second contract from 17 Oct 2026 with no fee.
- 75 of 120 restaurants (62.5%) changed commission rate on 17 Oct:
  43 decreased by 2.5 percentage points, 32 increased by 3 percentage points.

### Hypothesis tested
Because the change fell on one date, I checked whether a marketing campaign
caused it. Rejected: campaigns ran 26 Sept to 16 Nov, so nothing in the
campaigns starts or ends on 17 Oct; promos are customer discounts, not
restaurant commission; and the changes go both up and down.
More likely: an onboarding contract (with joining fee) followed by a
renegotiated standard contract. **To confirm with the business.**

### Finding F2
An order must use the commission rate in force **on the day it was placed**.
Using the current rate would misstate revenue from 1 to 16 October for
75 restaurants. Join rule:
`order.restaurant_id = contract.restaurant_id AND
 order.placed_at BETWEEN contract.effective_from AND contract.effective_to`

### Data quality checks to build
- No two contracts for the same restaurant overlap in dates.
- No gaps between one contract's end and the next one's start.
- Every restaurant in `restaurants` has a contract.

### Load strategy
The brief says the sheets are static, and the file is tiny, so: full reload
each run. History is already inside the data (validity dates), so the
pipeline does not need to build it.

## 5.3 Decision: ingestion tool

### Context
The pipeline must extract from three sources (Supabase PostgreSQL, the
bootcamp's S3 bucket in another AWS account, and four Google Sheets) and
land raw, unprocessed Parquet with load-time metadata in our own S3 raw
bucket. Apache Airflow must orchestrate extraction. The brief describes
CDEBite as a company whose "order volume has scaled rapidly" and whose data
"has become fragmented across disconnected tools".

### Stakeholder assumption
Acting as the stakeholder, I assume CDEBite is in its **mid-growth phase**
and will add more types of data source (for example CRM, marketing or
payment platforms). If CDEBite were an early-stage startup with a stable,
small set of sources, option A below would be the better choice.

### Options considered
| Option | Assessment |
|---|---|
| A. Custom Python extractors run as Airflow tasks | Not chosen. Cheapest to run (fits on a t3.large) and gives full control of idempotency through deterministic, overwritten file paths. But every new *type* of source needs a connector to be written, tested and maintained (authentication, pagination, rate limits, schema changes), so engineering time grows with each source, and moving to a connector platform later would mean re-doing ingestion for every source. |
| **B. Airbyte (self-hosted), triggered by Airflow** | **Chosen.** Pre-built connectors for all three source types, and for most sources CDEBite is likely to add, so a new source is configuration rather than new code. Airflow triggers each sync with `AirbyteTriggerSyncOperator`. Airbyte adds `_airbyte_extracted_at` to every record, meeting the load-time metadata requirement, and writes Parquet to S3. |
| C. Hybrid (Airbyte for Supabase and Sheets, custom Python for S3) | Not chosen: saves no resources (Airbyte must run either way) and means two ingestion patterns, and two idempotency designs, to build and explain. |
| D. Airbyte Cloud | Not chosen: a further vendor, account and bill, and source credentials and data passing through a third party. |

### Decision
- Airbyte (self-hosted, installed with `abctl`) runs on the same EC2 instance
  as Airflow, behind the same security group (no inbound rules). Its UI is
  reached only through Session Manager.
- All three sources are ingested through Airbyte to the S3 raw bucket in
  Parquet.
- Airflow orchestrates: it triggers each Airbyte connection, then runs dbt.
- The Airbyte version is pinned to a release after the 25 November 2026
  platform-image advisory.

### Idempotency design
Airbyte does not make repeated runs safe by itself: Airflow's documentation
for the operator states that re-triggering does not guarantee idempotency,
and Airbyte's S3 destination writes a new, timestamped file on every sync.
So idempotency is designed in two layers:
1. **Sync mode per table:** full refresh where tables are small or have no
   change marker (e.g. couriers, Google Sheets); incremental by cursor where
   one exists (e.g. `orders.updated_at`). Per-table choices are recorded in
   decision 5.4.
2. **Deduplication in dbt staging:** one row per business key, keeping the
   row with the latest `_airbyte_extracted_at`. Whatever lands in raw,
   staging always holds one correct row per record.

### Consequences (changes to 5.2)
- Instance upgraded from t3.large (8 GiB) to **t3.xlarge (16 GiB)**:
  Airflow needs ~8 GB and Airbyte needs 8 GB in low-resource mode.
- Disk increased to **50 GB gp3**: Airbyte's platform and connector images
  are large.
- **Daily EBS snapshots (7-day retention) via Amazon Data Lifecycle Manager**,
  replacing "no snapshots": Airbyte's connection settings and incremental
  state live on the instance's disk and cannot be rebuilt from Git.
- Source credentials are stored in Airbyte's database as well as our
  secrets store.

### Trade-offs accepted
- About $9/month more than option A (see cost note).
- A second application to run, update and secure: Airbyte platform and
  connector upgrades, its own login, its own stored secrets, and third-party
  software supply-chain risk.
- Slower daily start-up: Airbyte's internal Kubernetes cluster must start
  each time the instance starts.
- Connection settings are configured in Airbyte's UI, so each one is
  documented in the README (source, sync mode, cursor, destination path).

### Principles applied (adapted from *Fundamentals of Data Engineering*)
- **Avoid undifferentiated heavy lifting:** writing connectors is not
  CDEBite's competitive advantage; adopting proven connectors frees
  engineering time for modelling and data quality.
- **Architect for scalability (extensibility):** new sources become
  configuration, not code.
- **Make reversible decisions:** the raw layer has a fixed contract (Parquet,
  agreed S3 paths, load-time column), so the ingestion tool can be replaced
  without changing dbt or Redshift.
- **Prioritise security:** UI never exposed; version pinned after a known
  advisory; supply-chain risk recorded.

### Cost note (Frankfurt, per month, ~60 running hours)
| Item | Calculation | Option A | **Option B (chosen)** |
|---|---|---|---|
| EC2 | t3.large $0.0960 vs t3.xlarge $0.1920, × 60 h | $5.76 | **$11.52** |
| Public IPv4 (while running) | $0.005 × 60 h | $0.30 | **$0.30** |
| EBS gp3 | 30 GB vs 50 GB × $0.08 | $2.40 | **$4.00** |
| EBS snapshots (daily, 7 days, incremental) | ~20 GB used + daily changes × $0.05 | — | **≈ $1.25** |
| **Orchestration + ingestion subtotal** | | **$8.46** | **≈ $17.07** |
Difference ≈ $8.61/month, accepted for extensibility.

### References
- Airflow AirbyteTriggerSyncOperator (idempotency note): https://airflow.apache.org/docs/apache-airflow-providers-airbyte/stable/operators/airbyte.html
- Airbyte resource requirements: https://docs.airbyte.com/using-airbyte/getting-started/oss-quickstart
- Airbyte metadata fields (`_airbyte_extracted_at`): https://docs.airbyte.com/platform/understanding-airbyte/airbyte-metadata-fields
- Airbyte S3 destination (file paths): https://docs.airbyte.com/integrations/destinations/s3
- Airbyte release notes (25 November advisory): https://docs.airbyte.com/release_notes/self-managed/v-2.5
- EBS snapshot pricing (incremental, $0.05/GB-month reference): https://aws.amazon.com/ebs/pricing/ and https://docs.aws.amazon.com/prescriptive-guidance/latest/optimize-costs-microsoft-workloads/ebs-migrate-ebs-snapshots.html
- t3.xlarge Frankfurt rate: https://calculator.aws

## 5.4 Decision: load strategy per table

### Context
Airbyte (5.3) ingests all sources to the S3 raw bucket in Parquet. Each
table needs a sync mode: how the source is read (full refresh or
incremental by cursor) and how the destination writes (overwrite or append).

### How each table was assessed
For each table: (1) do rows change after creation? (2) is there a reliable
change marker? (3) how big is it and how fast does it grow? (4) can data
arrive late? (5) can rows be deleted?

### Facts from the official documentation that shape the decision
- Airbyte's S3 destination supports Full Refresh Overwrite, Full Refresh
  Append and Incremental Append, but **not** Append + Deduped, so
  deduplication must happen in dbt.
- Full Refresh Overwrite deletes all previous data on a successful sync,
  and a failed run can leave mixed generations until the next success.
- Airbyte cursors are inclusive: the latest row can be re-sent on each sync,
  so incremental syncs produce some duplicates by design.
- The Google Sheets source supports full refresh only.
- The S3 source reads files incrementally, oldest to newest, and does not
  replicate deletions.

### Principle: the raw layer is append-only
Raw is never overwritten or deleted. Every table uses an **Append** mode.
dbt staging deduplicates every table to one row per business key, keeping
the row with the latest `_airbyte_extracted_at`. This gives:
- one idempotency pattern for all tables (re-runs and inclusive-cursor
  repeats are removed in staging);
- the ability to rebuild any model from raw if a bug is found;
- an audit trail of what each source said on each day, which serves the
  reliability and reconciliation problem.

### Per-table decisions
| Table | Source | Rows change? | Change marker | Size / growth | Sync mode | Cursor | Dedup key in staging |
|---|---|---|---|---|---|---|---|
| users | Supabase | Yes (status, contact details) | `updated_at` | Grows with customers | Incremental \| Append | `updated_at` | `user_id` |
| restaurants | Supabase | Yes (prep time, active flag) | `updated_at` | Small | Incremental \| Append | `updated_at` | `restaurant_id` |
| orders | Supabase | Yes: each milestone updates the row (accumulating snapshot) | `updated_at` | Grows with activity | Incremental \| Append | `updated_at` | `order_id` |
| order_items | Supabase | Assumed no (insert-only lines) | `created_at` only | Grows with activity | Incremental \| Append | `created_at` | `order_item_id` |
| payments | Supabase | Yes (status moves from pending to success/failed) | `updated_at` | Grows with activity | Incremental \| Append | `updated_at` | `payment_id` |
| couriers | Supabase | Rarely | **None** | Small (~150) | Full Refresh \| Append | — | `courier_id` (latest extraction) |
| app_events | S3 (bootcamp) | No (events) | New files | Large, fast-growing | Incremental \| Append | file modified time (source-defined) | `event_id` |
| driver_gps_pings | S3 (bootcamp) | No (events) | New files | Largest, fastest-growing | Incremental \| Append | file modified time (source-defined) | `ping_id` |
| 4 Google Sheets | Google Sheets | Static | None (connector supports full refresh only) | Tiny | Full Refresh \| Append | — | sheet's own ID column (latest extraction) |

### Notes on specific tables
- **couriers:** changed from "overwrite" to **Full Refresh | Append** so that
  4.1's reversibility claim holds: Overwrite would delete each previous
  daily copy. dbt keeps only the latest extraction for the warehouse table.
-  **order_items:** incremental by `created_at` assumes lines are never edited
  after creation; an edited line keeps its original `created_at`, so the
  edit would never be re-sent and raw would keep the old quantity and
  amount. Control: a daily dbt reconciliation test checks that
  `orders.subtotal_amount` equals the sum of `order_items.line_total` for
  each order (orders has `updated_at`, so edited subtotals do arrive). If
  the test finds mismatches, switch this table to Full Refresh | Append and
  recommend CDEBite add `updated_at` to `order_items` at the source.

- **orders, payments:** Append keeps every version of each row, so status
  history (e.g. when an order moved to "cancelled") is available in raw,
  not just the latest state.
- **app_events, driver_gps_pings:** late-arriving partitions are picked up
  because the S3 source reads by file modification time, not by partition
  date; a late file for an old date is still a new file. Duplicate retries
  (named in the brief) are removed by dedup on `event_id` / `ping_id`.

### Options considered and rejected
| Option | Why not |
|---|---|
| Full Refresh \| Overwrite for small tables | Deletes previous copies, breaking the append-only raw principle and 4.1's reversibility claim. |
| Postgres "Standard (xmin)" replication (would detect changed couriers without `updated_at`) | Requires a full table scan anyway, cannot capture deletions, and is unreliable after transaction-ID wraparound; the table it would help (couriers) is small enough to copy whole. |
| Change Data Capture | Needs database settings and replication rights we do not have (see 4.1). |
| Incremental \| Append + Deduped | Not supported by the S3 destination. |

### Known limitation: hard deletes
None of the chosen modes captures rows deleted at the source (cursor-based
sync and the S3 source cannot see deletions). If Supabase hard-deletes a row,
raw and the warehouse keep it. Mitigations: couriers and the Sheets are full
copies, so deletions show up as missing in the latest extraction.
**Recommendation to CDEBite:** use soft deletes at source (a status column,
as `users.account_status` already does) rather than removing rows.

### Principles applied (adapted from *Fundamentals of Data Engineering*)
- **Plan for failure:** append-only raw plus staging dedup makes every re-run
  harmless.
- **Make reversible decisions:** raw keeps every version, so any model can be
  rebuilt.
- **Embrace FinOps:** incremental reads for the large, fast-growing tables;
  full copies only for small ones.
- **Prioritise security / data management:** an auditable record of what each
  source said, supporting reconciliation.

### Cost note
Storage classes: no transition to Standard-IA for now. IA bills every
object as at least 128 KB for at least 30 days, and many raw files
(e.g. couriers ≈ 15 KB) are smaller, so moving them would raise cost.
Revisit after profiling the event partitions: transition only objects
over 128 KB.

### References
- Airbyte sync modes: https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes
- Airbyte S3 destination (supported modes, Overwrite behaviour, Parquet): https://docs.airbyte.com/integrations/destinations/s3
- Incremental Append, inclusive cursors: https://docs.airbyte.com/understanding-airbyte/connections/incremental-append
- Postgres source (xmin, CDC): https://docs.airbyte.com/integrations/sources/postgres
- Postgres xmin limitations: https://docs.airbyte.com/integrations/sources/postgres/postgres-troubleshooting
- S3 source (incremental by file, no delete replication): https://docs.airbyte.com/integrations/sources/s3
- Google Sheets source (full refresh only): https://docs.airbyte.com/integrations/sources/google-sheets


