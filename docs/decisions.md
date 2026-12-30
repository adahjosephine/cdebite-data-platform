# Decision log

Decisions are grouped by milestone, in the order the platform is built.
Each entry records the context, the options considered, the decision, the
trade-offs accepted and the principles applied (adapted from
*Fundamentals of Data Engineering*, Reis & Housley).

The platform was first designed on AWS. That design is kept for reference
in [archive/aws/](../archive/aws/); the table at the end of this file shows
what changed.

| Milestone | Scope | Decisions |
|---|---|---|
| M0 | Platform | D-M0-1 |
| M1 | Foundation: Terraform, state, raw storage | D-M1-1 to D-M1-2 |
| M2 | Ingestion | D-M2-1 to D-M2-6 |

---

# M0: Platform

## D-M0-1: Move the platform from AWS to Google Cloud

### Context
I designed the platform on AWS first (see `archive/aws/`). My AWS account was suspended for identity verification before I could deploy anything (details in `archive/aws/README.md`), and the deadline couldn't wait for it.

### Options considered
Stay on AWS and wait: blocked for an unknown time. Azure: free credit lasts only 30 days. GCP: $300 credit valid for 90 days, so more room to experiment, and the brief explicitly allows GCS and BigQuery.

### Decision
Build on Google Cloud. My own GCP sign-up required a prepayment before it would activate, which I didn't proceed with. A colleague created a project for me (`josephine2468`) under his free trial billing account, with the Editor and Project IAM Admin roles.

### Trade-offs accepted
1. The source data stays in the bootcamp AWS account, so ingestion is now cross-cloud.
2. The project runs on a colleague's free trial billing account, so the credit is shared with anything else he runs.

### Mitigation
Everything is in Terraform, with the project ID as a variable. If the project ends, I can rebuild in another project by changing one value (*make reversible decisions*).

---

# M1: Foundation

## D-M1-1: Region, Terraform state and Terraform identity

### Context
The brief requires all cloud infrastructure to be provisioned with
Terraform, with the Terraform state file kept in cloud object storage.
Before any data can land, three things must be fixed: where resources live,
where Terraform keeps its state, and which identity Terraform acts as.

### Options considered: region
| Option | Assessment |
|---|---|
| **europe-west3 (Frankfurt)** | **Chosen.** Closest to the bootcamp S3 source data (eu-central-1, Frankfurt), so raw data travels the shortest distance. In the EU. |
| europe-southwest1 (Madrid) | Closest to CDEBite's Portuguese customers, but the data comes from Frankfurt, not from customers directly. |


### Options considered: Terraform identity
| Option | Assessment |
|---|---|
| **A. My own Google login (Application Default Credentials)** | **Chosen for now.** Two commands to set up. Terraform acts with my full rights (Editor, Project IAM Admin). |
| B. A dedicated Terraform service account, impersonated | Least privilege and a clear audit trail, but extra setup before any infrastructure exists. Deferred to M6, when Airflow also needs a service account. |

### Decision
- **Region:** `europe-west3` for all resources. BigQuery datasets will use
  the same location, so loads from Cloud Storage work.
- **State:** a GCS bucket, `cdebite-tfstate-josephine2468`, created by a
  separate bootstrap configuration (`terraform/bootstrap`), whose own small
  state stays local and git-ignored. The bucket has versioning (old state
  versions recoverable), uniform bucket-level access (IAM only, no per-object
  permissions), public access prevention enforced, and `prevent_destroy`.
  The GCS backend locks state natively, so two runs cannot write at once.
- **Identity:** option A, recorded as temporary.

### Trade-offs accepted
- Terraform runs with more permissions than it needs until M6.
- My credentials file (`~/.config/gcloud/application_default_credentials.json`)
  sits on my laptop and must be treated like a password. It is outside the
  repository, so it cannot be committed.

### Principles applied
- **Prioritise security:** state bucket private by design and protected
  from deletion; credentials never in the repository.
- **Plan for failure:** state versioning allows recovery from a bad run.
- **Make reversible decisions:** the identity can be switched to a service
  account without changing any resource.

### References
- Terraform GCS backend (state locking): https://developer.hashicorp.com/terraform/language/backend/gcs
- Application Default Credentials: https://cloud.google.com/docs/authentication/application-default-credentials
- Cloud Storage locations: https://cloud.google.com/storage/docs/locations
- BigQuery locations: https://cloud.google.com/bigquery/docs/locations
- Terraform `lifecycle` meta-argument (`prevent_destroy`): https://developer.hashicorp.com/terraform/language/meta-arguments/lifecycle

## D-M1-2: Raw data lake bucket

### Context
Every source lands raw, unprocessed Parquet in one place before it is loaded
into the warehouse (the brief's raw layer). The Terraform state bucket from
D-M1-1 holds only Terraform's state, so data needs a bucket of its own. The
infrastructure for the platform lives in `terraform/main`, whose state is
stored remotely in the D-M1-1 bucket under the `main` prefix.

### Options considered
| Setting | Options | Chosen | Why |
|---|---|---|---|
| Storage class | Standard, Nearline, Coldline, Archive | **Standard** | Raw files are read often by BigQuery and dbt while the platform is built; colder classes charge per read and have minimum storage periods. |
| Versioning | On, off | **On** | Raw is append-only (D-M2-2): nothing should ever be overwritten or deleted. If it happens by mistake, the previous version is recoverable. |
| Old versions kept for | Forever, a fixed period | **30 days** after being replaced or deleted | Keeps the safety net without paying to store old copies indefinitely. 30 days is well beyond how quickly a mistake would be noticed. |
| Protect from deletion (`prevent_destroy`) | Yes, no | **No** | The bucket must be deletable with `terraform destroy` when the project ends, to stop costs on the shared billing account (D-M0-1). |

### Decision
A bucket named `cdebite-lake-raw-josephine2468` in `europe-west3`, created
in `terraform/main` with the settings above, plus uniform bucket-level
access and public access prevention enforced (as in D-M1-1). Terraform
outputs its name and its URL (`gs://cdebite-lake-raw-josephine2468`) for
use by later milestones.

### Trade-offs accepted
- Standard costs more per GB than colder classes; at this data size the
  difference is pennies.
- A mistaken overwrite or deletion is recoverable for 30 days only.

### Principles applied
- **Plan for failure:** versioning makes accidental overwrites and deletions
  recoverable.
- **Embrace FinOps:** old versions are removed automatically after 30 days.
- **Make reversible decisions:** no deletion protection, so the whole
  platform can be removed cleanly at the end.
- **Prioritise security:** private by design (uniform access, public access
  prevention).

### References
- `google_storage_bucket` resource (arguments, `lifecycle_rule`): https://registry.terraform.io/providers/hashicorp/google/latest/docs/resources/storage_bucket
- Storage classes: https://cloud.google.com/storage/docs/storage-classes
- Object versioning: https://cloud.google.com/storage/docs/object-versioning
- Object Lifecycle Management: https://cloud.google.com/storage/docs/lifecycle
---

# M2: Ingestion

## D-M2-1: Ingestion tool

### Context
The pipeline must extract from three sources (Supabase PostgreSQL, the
bootcamp's S3 bucket in another AWS account, and four Google Sheets) and
land raw, unprocessed Parquet with load-time metadata in our own GCS raw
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
| A. Custom Python extractors run as Airflow tasks | Not chosen. Cheapest to run (fits on a smaller machine) and gives full control of idempotency through deterministic, overwritten file paths. But every new *type* of source needs a connector to be written, tested and maintained (authentication, pagination, rate limits, schema changes), so engineering time grows with each source, and moving to a connector platform later would mean re-doing ingestion for every source. |
| **B. Airbyte (self-hosted), triggered by Airflow** | **Chosen.** Pre-built connectors for all three source types, and for most sources CDEBite is likely to add, so a new source is configuration rather than new code. Airflow triggers each sync with `AirbyteTriggerSyncOperator`. Airbyte adds `_airbyte_extracted_at` to every record, meeting the load-time metadata requirement, and writes Parquet to GCS. |
| C. Hybrid (Airbyte for Supabase and Sheets, custom Python for S3) | Not chosen: saves no resources (Airbyte must run either way) and means two ingestion patterns, and two idempotency designs, to build and explain. |
| D. Airbyte Cloud | Not chosen: a further vendor, account and bill, and source credentials and data passing through a third party. |

### Decision
- All three sources are ingested through Airbyte (self-hosted, installed
  with `abctl`) to the GCS raw bucket in Parquet.
- Airflow orchestrates: it triggers each Airbyte connection, then runs dbt.


### Idempotency design
Airbyte does not make repeated runs safe by itself: Airflow's documentation
for the operator states that re-triggering does not guarantee idempotency,
and Airbyte's GCS destination writes a new, timestamped file on every sync.
So idempotency is designed in two layers:
1. **Sync mode per table:** full refresh where tables are small or have no
   change marker (e.g. couriers, Google Sheets); incremental by cursor where
   one exists (e.g. `orders.updated_at`). Per-table choices are recorded in
   D-M2-2.
2. **Deduplication in dbt staging:** one row per business key, keeping the
   row with the latest `_airbyte_extracted_at`. Whatever lands in raw,
   staging always holds one correct row per record.

### Trade-offs accepted
- More compute than option A: Airbyte needs about 8 GB of memory on its own.
- A second application to run, update and secure: Airbyte platform and
  connector upgrades, its own login, its own stored secrets, and third-party
  software supply-chain risk.
- Slower daily start-up: Airbyte's internal Kubernetes cluster must start
  each time the machine starts.
- Connection settings are configured in Airbyte's UI, so each one is
  documented in the README (source, sync mode, cursor, destination path).

### Principles applied
- **Avoid undifferentiated heavy lifting:** writing connectors is not
  CDEBite's competitive advantage; adopting proven connectors frees
  engineering time for modelling and data quality.
- **Architect for scalability (extensibility):** new sources become
  configuration, not code.
- **Make reversible decisions:** the raw layer has a fixed contract (Parquet,
  agreed storage paths, load-time column), so the ingestion tool can be
  replaced without changing dbt or the warehouse.
- **Prioritise security:** UI never exposed; version pinned after a known
  advisory; supply-chain risk recorded.

### References
- Airflow AirbyteTriggerSyncOperator (idempotency note): https://airflow.apache.org/docs/apache-airflow-providers-airbyte/stable/operators/airbyte.html
- Airbyte resource requirements: https://docs.airbyte.com/using-airbyte/getting-started/oss-quickstart
- Airbyte metadata fields (`_airbyte_extracted_at`): https://docs.airbyte.com/platform/understanding-airbyte/airbyte-metadata-fields
- Airbyte GCS destination (sync modes, file paths, Parquet): https://docs.airbyte.com/integrations/destinations/gcs
- Airbyte release notes (25 November advisory): https://docs.airbyte.com/release_notes/self-managed/v-2.5

## D-M2-2: Load strategy per table

### Context
Airbyte (D-M2-1) ingests all sources to the GCS raw bucket in Parquet. Each
table needs a sync mode: how the source is read (full refresh or
incremental by cursor) and how the destination writes (overwrite or append).

### How each table was assessed
For each table: (1) do rows change after creation? (2) is there a reliable
change marker? (3) how big is it and how fast does it grow? (4) can data
arrive late? (5) can rows be deleted?

### Facts from the official documentation that shape the decision
- Airbyte's GCS destination supports Full Refresh Overwrite, Full Refresh
  Append and Incremental Append, but **not** the Deduped modes, so
  deduplication must happen in dbt.
- Full Refresh Overwrite replaces all previous data for a stream.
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
- **couriers:** **Full Refresh | Append** rather than Overwrite, so that
  D-M2-3's reversibility claim holds: Overwrite would delete each previous
  daily copy. dbt keeps only the latest extraction for the warehouse table.
- **order_items:** incremental by `created_at` assumes lines are never edited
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
| Full Refresh \| Overwrite for small tables | Deletes previous copies, breaking the append-only raw principle and D-M2-3's reversibility claim. |
| Postgres "Standard (xmin)" replication (would detect changed couriers without `updated_at`) | Requires a full table scan anyway, cannot capture deletions, and is unreliable after transaction-ID wraparound; the table it would help (couriers) is small enough to copy whole. |
| Change Data Capture | Needs database settings and replication rights we do not have (see D-M2-3). |
| Incremental \| Append + Deduped | Not supported by the GCS destination. |

### Known limitation: hard deletes
None of the chosen modes captures rows deleted at the source (cursor-based
sync and the S3 source cannot see deletions). If Supabase hard-deletes a row,
raw and the warehouse keep it. Mitigations: couriers and the Sheets are full
copies, so deletions show up as missing in the latest extraction.
**Recommendation to CDEBite:** use soft deletes at source (a status column,
as `users.account_status` already does) rather than removing rows.

### Principles applied
- **Plan for failure:** append-only raw plus staging dedup makes every re-run
  harmless.
- **Make reversible decisions:** raw keeps every version, so any model can be
  rebuilt.
- **Embrace FinOps:** incremental reads for the large, fast-growing tables;
  full copies only for small ones.
- **Prioritise security / data management:** an auditable record of what each
  source said, supporting reconciliation.

### References
- Airbyte sync modes: https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes
- Airbyte GCS destination (supported modes, Parquet): https://docs.airbyte.com/integrations/destinations/gcs
- Incremental Append, inclusive cursors: https://docs.airbyte.com/understanding-airbyte/connections/incremental-append
- Postgres source (xmin, CDC): https://docs.airbyte.com/integrations/sources/postgres
- Postgres xmin limitations: https://docs.airbyte.com/integrations/sources/postgres/postgres-troubleshooting
- S3 source (incremental by file, no delete replication): https://docs.airbyte.com/integrations/sources/s3
- Google Sheets source (full refresh only): https://docs.airbyte.com/integrations/sources/google-sheets

## D-M2-3: Couriers load strategy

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
`restaurants.city`, because the delivery starts there.

### Options considered
| Option | Why not chosen |
|---|---|
| **A. Full reload each run** | **Chosen** |
| B. Full snapshot + change detection (Type 2 Slowly Changing Dimension, dbt snapshot `check` strategy) | Keeps history we do not need; extra build and test effort |
| C. Load only new couriers by `created_at` | Silently misses edits to existing couriers; hidden data loss |
| D. Change Data Capture (PostgreSQL logical replication) | Needs database settings and replication rights we do not have (read-only credentials), always-on infrastructure (e.g. Debezium + Kafka), and risks filling the production database's disk if the reader stops |

### Decision
Full reload of `couriers` on every run, replacing the previous copy in the
warehouse. Each raw extract is still landed in GCS with load metadata, and
kept (D-M2-2).

### Trade-offs accepted
- No record of past courier attributes in the courier table itself.
- Revisit if the business later needs registered-vehicle history.

### Principles applied
- **Embrace FinOps:** the table is tiny, so reloading costs almost nothing.
- **Make reversible decisions:** raw daily extracts stay in GCS, so history can be rebuilt later if needed.
- **Plan for failure:** a full reload is idempotent, so an Airflow retry cannot create duplicates.

### Observed
No courier changed city or vehicle across 3,472 October shifts.

## D-M2-4: Source analysis: restaurant_commission_contracts (Google Sheet)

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

## D-M2-5: Where Airbyte runs during development

### Context
D-M2-1 chose self-hosted Airbyte. Before paying for cloud compute, the
connection from source to raw bucket had to be proven to work.

### Options considered
| Option | Assessment |
|---|---|
| **A. My laptop (WSL, Docker Desktop, `abctl local install`)** | **Chosen until M6.** No cost; fastest start. WSL has 15 GB memory and 8 CPUs, above Airbyte's recommended 4 CPUs and 8 GB. |
| B. A Compute Engine VM now | Runs without my laptop, but bills from day one and needs a VM, network and remote access before any data has moved. |

### Decision
Airbyte runs locally on my laptop, so each connection can be confirmed to
transfer data correctly from source to raw bucket. In M6, once all sources
work, Airbyte moves to a VM together with Airflow, with fresh keys for its
service accounts (D-M2-6). Airbyte is pinned to Helm chart **2.6.1**
(after the 25 November 2026 advisory, D-M2-1), installed with
`abctl local install --chart-version 2.6.1`.

### Trade-offs accepted
- Syncs run only while my laptop is on; there is no unattended schedule until M6.
- Connections are recreated on the VM in M6, from the settings documented in the README.
- Company practice: development on a laptop is common, production on one is
  not, and many companies forbid real customer data on personal machines.
  This is acceptable here because the bootcamp's CDEBite data is synthetic.

### Principles applied
- **Embrace FinOps:** no compute cost until the pipeline is proven.
- **Make reversible decisions:** the raw layer contract (Parquet, same
  bucket and paths) is the same wherever Airbyte runs.

### References
- Airbyte quickstart (resources, `abctl`): https://docs.airbyte.com/using-airbyte/getting-started/oss-quickstart

## D-M2-6: Identities for Airbyte

### Context
Airbyte needs to read the Google Sheets and write to the raw bucket. Airbyte's
GCS destination accepts HMAC keys only; its Google Sheets source accepts a
service account key.

### Options considered
| Option | Assessment |
|---|---|
| One service account for both jobs | Not chosen: permissions belong to the account, not the key, so a leaked Sheets key could also write to the lake. |
| **Two service accounts, one job each** | **Chosen:** each credential can do exactly one thing. |

### Decision
Two service accounts, created by Terraform (`terraform/main/iam.tf`):
- **`airbyte-sheets-reader`** calls the Google Sheets API. It has **no roles
  in the project**; its only access is the four sheets shared with it as
  Viewer. Google checks each request against those shares. Credential: a
  JSON key, pasted into each Airbyte source.
- **`airbyte-lake-writer`** writes the Parquet files Airbyte produces to the
  raw bucket. It has **Storage Object User on the lake bucket only**: create,
  read, list and delete objects (Airbyte's connection check writes and
  deletes a probe file). Credential: an HMAC key, pasted into the Airbyte
  destination.

Keys are created with `gcloud`, not Terraform, so secrets never enter
Terraform state. The JSON key is stored outside the repository in
`~/.secrets` (readable by my user only); the HMAC secret is held only by
Airbyte.

### Access flow

    GCP PROJECT josephine2468  (created and permissions set by Terraform)
    │
    ├── APIs switched on:  iam, sheets
    │
    ├── airbyte-sheets-reader   (service account, NO project roles)
    │     └── credential: JSON key  ──► pasted into each Airbyte SOURCE
    │
    ├── airbyte-lake-writer     (service account)
    │     ├── role: Storage Object User on the lake bucket ONLY
    │     └── credential: HMAC key  ──► pasted into the Airbyte DESTINATION
    │
    └── cdebite-lake-raw-josephine2468   (bucket)

    GOOGLE DRIVE (outside GCP)
    └── 4 sheets, each SHARED with airbyte-sheets-reader as Viewer

    THE FLOW WHEN YOU CLICK "SYNC NOW"

     Google Sheet ──(1)──► Airbyte ──(2)──► lake bucket
     (shared with          (laptop)         airbyte/google_sheets/<table>/<date>_<epoch>_0.parquet
      the reader)

     (1) READ:  Airbyte calls the Sheets API as airbyte-sheets-reader (JSON key).
                Google checks: is the sheet shared with this identity? → yes → rows returned.
     (2) WRITE: Airbyte converts rows to Parquet, adds _airbyte_* columns, and uploads
                as airbyte-lake-writer (HMAC key).
                Google checks: does this identity have a role on this bucket? → yes → file stored.

### Trade-offs accepted
- Long-lived keys exist (Airbyte's connectors require them). They are deleted
  and recreated when Airbyte moves to the VM in M6, and deleted at project end.
- Two accounts and two keys to manage instead of one.

### Principles applied
- **Prioritise security:** least privilege; one job per identity; no secrets
  in Terraform state or Git.
- **Make reversible decisions:** keys can be rotated without changing any
  infrastructure.

### References
- Airbyte GCS destination (HMAC only, required role, probe file): https://docs.airbyte.com/integrations/destinations/gcs
- Airbyte Google Sheets source: https://docs.airbyte.com/integrations/sources/google-sheets
- HMAC keys: https://cloud.google.com/storage/docs/authentication/managing-hmackeys
- Service account keys: https://cloud.google.com/iam/docs/keys-create-delete
- `google_storage_bucket_iam_member`: https://registry.terraform.io/providers/hashicorp/google/latest/docs/resources/storage_bucket_iam

---

# Reference: AWS design → GCP

The original AWS design (decisions, architecture diagrams, Terraform code)
is in [archive/aws/](../archive/aws/). It was never deployed.

| Concern | AWS (archived) | GCP (current) | Decided in |
|---|---|---|---|
| Cloud provider | AWS | Google Cloud | D-M0-1 |
| Region | eu-central-1 (Frankfurt) | europe-west3 (Frankfurt) | D-M1-1 |
| Terraform state | S3 bucket, native lock file | GCS bucket, native locking | D-M1-1 |
| Terraform identity | IAM Identity Center user | Own Google login (ADC), temporary | D-M1-1 |
| Raw storage destination for Airbyte | S3 | Cloud Storage (GCS) | D-M2-1 |
| Raw bucket, old versions kept | 90 days (S3) | 30 days (GCS) | D-M1-2 |
| Where Airbyte runs | EC2 instance, with Airflow | Laptop until M6, then a VM | D-M2-5 |
| Airbyte credentials | Secrets in SSM Parameter Store | Two service accounts; keys created with gcloud | D-M2-6 |
