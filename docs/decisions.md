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

## 5.1 Decision: data warehouse

### Context
CDEBite needs one central place to store modelled data (dbt outputs) and run
SQL for transformations, analytics and future ML. The raw layer is S3 in
Frankfurt (eu-central-1), and the brief requires all infrastructure, including
the warehouse, to be provisioned with Terraform.

### How I compared the options
By function (what I pay for each thing the system does), not by brand:
storage, compute, data transfer, requests, idle cost, and people cost
(setup, learning, extra accounts).

### Options considered
| Option | Assessment |
|---|---|
| **Redshift Serverless** | **Chosen.** AWS manages compute capacity; billed per second only while working (60-second minimum), so little idle cost for a once-a-day pipeline. S3 to Redshift in the same region has no transfer charge. Provisioned with the same Terraform AWS provider as S3 and IAM. |
| Redshift Provisioned | Not chosen: bills every hour the cluster exists, even when idle. Wasteful for a pipeline active minutes a day. |
| Databricks (Free Edition, which I have access to) | Not chosen: one 2X-Small SQL warehouse, no account-level APIs (cannot be Terraformed properly), not licensed for commercial use, and reading from S3 is reported not to work. |
| Databricks (Premium) | Would be viable: removes the blockers above, and handles nested data and ML more naturally. Not chosen because it adds a second vendor, account and bill (DBUs plus AWS machines unless serverless), and more setup. Redshift wins on simplicity and one ecosystem, not by default. |
| BigQuery / Snowflake | Not seriously considered: everything else is in AWS, so a different cloud means cross-cloud transfer charges and another account, without a business need that justifies it. |

### Decision
Amazon Redshift Serverless in eu-central-1, at the minimum base capacity
(4 RPUs), with a maximum RPU-hour usage limit as a spending cap.

### Trade-offs accepted
- Nested JSON (`app_events.event_properties`) is less natural in Redshift.
  It will be stored as `SUPER` or flattened in dbt staging.
- Less use of my existing Databricks experience.

### Implications of this choice
- Redshift Serverless still runs inside my own network: it needs a VPC,
  subnets in at least two Availability Zones (for resilience), and a
  security group (firewall), all provisioned with Terraform. This adds build
  effort and one more design decision: how my tools outside the network
  connect to it.

### Principles applied (adapted from *Fundamentals of Data Engineering*, Chapter 3)
- **Choose common components wisely:** S3, IAM and Redshift share one AWS
  identity and access system and integrate natively; other AWS tools
  (Athena, Glue) and future teams can use the same components.
- **Embrace FinOps:** pay only while working; usage limit caps spending.
- **Prioritise security:** one IAM system, warehouse inside a private VPC.

### Cost note
**Formula:** RPUs × price per RPU-hour × active hours.
- Price: *Frankfurt Redshift Serverless RPU-hour price from
  https://calculator.aws, $55.02/month at 4 RPUs for 1 hour a day*
- Assumption: ~10 minutes of active compute per daily run
  (replace with real figure from Airflow logs).
- Hours per month: 1 hour × 30.42 days (730 hours ÷ 24) = 30.42 hours
- RPU-hours: 4 × 30.42 = 121.7
- Rate: $55.02 ÷ 121.7 = $0.452 per RPU-hour in Frankfurt

My assumption was about 10 minutes of active compute a day, not an hour. That's $55.02 ÷ 6 ≈ $9.17 a month.

## 5.2 Decision: where Airflow runs, how it reaches Redshift, and how its cost is controlled

### Context
Redshift Serverless sits inside a private network (VPC). The orchestration
tools (Airflow and dbt) must reach it, and must also reach sources on the
public internet: Supabase PostgreSQL, the Google Sheets API, and Docker Hub
(to pull our image). CDEBite's pipeline is a **daily batch**, not streaming,
so compute is only needed for a short window each day.

### Options considered: how tools reach the warehouse
| Option | Assessment |
|---|---|
| A. Redshift publicly accessible, firewall locked to my IP | Not chosen: exposes the warehouse to the internet; depends on each person's changing IP; every team member's laptop must be configured. |
| **B. Airflow on an EC2 instance inside the VPC** | **Chosen.** Resources stay inside my AWS account and network; the warehouse is never exposed; team access is managed centrally in IAM through AWS Systems Manager Session Manager, not per laptop. |
| C. Bastion host or VPN | Not chosen: Session Manager already gives private, IAM-controlled, audited access, so a bastion or VPN would duplicate that capability while adding another server or client software to secure and maintain. |

### Options considered: which subnet the EC2 instance sits in
| Option | Assessment |
|---|---|
| **B1. Public subnet, security group with no inbound rules** | **Chosen.** Outbound internet through the internet gateway at no charge. Security groups are stateful: replies to the instance's own requests return automatically, but with no inbound rules nobody can start a connection in. Cost: one auto-assigned public IPv4 address at $0.005/hour, charged only while running (it is released when the instance stops). |
| B2. Private subnet with NAT gateway | Not chosen: adds a second layer of protection (no public address at all), but the NAT gateway bills every hour it exists plus per GB processed (≈ $33/month at AWS's reference rate before data processing), about nine times the public IP cost. Revisit when CDEBite runs many instances or has stricter compliance requirements; moving to B2 adds a NAT gateway and changes one route table, so the change is additive. |

### Options considered: purchasing
| Option | Assessment |
|---|---|
| **On-demand** | **Chosen.** Billed per second only while running, no commitment. |
| Spot | Not chosen: AWS can reclaim spot capacity at short notice. The Airflow scheduler and its metadata database run on this one instance, so an interruption would stop runs and risk inconsistent run state. Spot suits stateless workers; revisit if the platform is split into an on-demand scheduler plus spot workers. |
| Savings Plans / Reserved Instances | Not chosen: they discount a 1- or 3-year commitment, which does not fit a workload of about two hours a day. |
| Dedicated instances or hosts | Not chosen: for compliance or licensing needs CDEBite does not have; higher cost. |

### Options considered: instance size
| Option | Assessment |
|---|---|
| t3.medium (2 vCPU, 4 GiB) | Not chosen: meets Airflow's stated minimum of 4 GB only before the operating system takes its share; Airflow's documentation warns that too little memory causes the webserver to keep restarting. |
| **t3.large (2 vCPU, 8 GiB)** | **Chosen.** Matches Airflow's "ideally 8GB" guidance. Right-sizing means the smallest size that runs reliably, not the smallest that runs at all. |
| t4g (Graviton, ARM) | Not chosen: cheaper per hour, but requires building the Docker image for ARM in CI/CD; with the instance stopped most of the day, the saving is about $1/month. |

### Decision
- Airflow runs in Docker on one **t3.large on-demand** EC2 instance, in a
  **public subnet**, with an **auto-assigned public IPv4 address** (not an
  Elastic IP) and a security group with **no inbound rules**.
- Access to the instance is through **Session Manager only**: no SSH keys,
  no open ports, permissions per person in IAM.
- Redshift Serverless stays private. Its security group allows port 5439
  **only from the EC2 instance's security group**.
- Disk: **30 GB gp3** EBS volume, **no snapshots**. Everything on the instance
  can be rebuilt from Git and the Docker image; the data lives in S3 and
  Redshift.
- **The instance runs only during the daily pipeline window:**
  1. An **EventBridge Scheduler** schedule starts the instance before the run.
  2. The **final DAG task stops the instance**, set to run whether earlier
     tasks succeeded or failed.
  3. A **second EventBridge schedule stops the instance** at a fixed later
     time as a safety net if a run hangs.

### Trade-offs accepted
- The Airflow UI is only available during the run window. Outside it, the
  instance is started manually (one console action or CLI command).
- B1's protection rests on the security group alone; mitigated by defining it
  in Terraform with no inbound rules and reviewing changes in Git.

### Principles applied (adapted from *Fundamentals of Data Engineering*, Chapter 3)
- **Embrace FinOps:** compute runs only while there is work; NAT gateway and
  long-term commitments avoided; Elastic IP avoided because it bills when idle.
- **Prioritise security:** warehouse never public; no inbound access to the
  EC2 instance; no SSH keys; access controlled per person in IAM.
- **Plan for failure:** on-demand for the stateful scheduler; the stop task
  runs even when the pipeline fails; a safety-net stop catches hung runs.
- **Make reversible decisions:** public-to-private subnet, and single
  instance to scheduler-plus-spot-workers, are both additive changes.
- **Choose common components wisely:** access, scheduling and networking all
  use native AWS services under one IAM identity system.

### Cost note (Frankfurt, per month, ~2 hours/day ≈ 60 running hours)
| Item | Calculation | Monthly |
|---|---|---|
| EC2 t3.large on-demand | $0.0960 × 60 h | $5.76 |
| Public IPv4 address (only while running) | $0.005 × 60 h | $0.30 |
| EBS 30 GB gp3 (billed even when stopped) | 30 GB × $0.08 | $2.40 |
| EventBridge Scheduler | 2 schedules, ~60 invocations | within free usage |
| **Subtotal (orchestration)** | | **$8.46** |
An always-on instance would cost ≈ $76/month for the same items:
this design saves about 89% on orchestration.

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


## 5.5 Decision: AWS account and identity setup

### Context
The bootcamp account gives my user permissions on S3 and SSM only, so it
is used to read sources. The platform is built in my own AWS account
(411474101821, Paid plan, Frankfurt).

### Decisions
- **Root user:** protected with MFA; no access keys; used only for initial
  setup (Identity Center, budget). Follows AWS root user best practice.
- **Daily access:** an IAM Identity Center user gives the CLI and Terraform
  short-lived credentials (`aws configure sso`), so no long-lived access
  keys are stored on my laptop.
- **Identity Center instance: Single-Region (Frankfurt)**, not the default
  Multi-Region (Frankfurt + Oregon). Multi-Region needs a customer-managed
  KMS key with ongoing charges, and its resilience adds little: if
  Frankfurt failed, the platform (also in Frankfurt) would be down anyway.
  Keeps identity data in the EU. Reversible: an additional Region can be
  added later.
- **CLI profiles:** `bootcamp` (read sources) and `capstone` (build
  platform), with no default profile, so every command must name its
  account and nothing is built in the wrong one by accident.
- **Cost guardrail:** $30/month budget with alerts at 80% and 100%.

### Known deviations from AWS best practice
- **AdministratorAccess permission set:** AWS recommends PowerUserAccess
  for development, but PowerUserAccess cannot manage IAM, and Terraform must
  create IAM roles (EC2 instance role, EventBridge Scheduler role).
  Mitigations: single user, MFA, one-hour sessions. Next step: a custom
  permission set limited to what Terraform needs.
- **Workloads in the management account:** Identity Center made this
  account the AWS Organizations management account, and AWS recommends
  keeping workloads in separate member accounts. Accepted for a
  single-person project to avoid the overhead of multiple accounts. Next
  step if CDEBite grows: a dedicated "data-platform" member account, with
  the Terraform-managed resources moved there.

### Principles applied
- **Prioritise security:** root locked down; short-lived credentials;
  explicit profiles.
- **Embrace FinOps:** Single-Region avoids KMS key charges; budget alert.
- **Make reversible decisions:** Region and account structure can both be
  extended later.

## 5.6 Decision: container registry

- **Amazon ECR, private repository `cdebite-pipeline`, in my account.**
  Same Region and IAM as the platform; the EC2 instance pulls using its
  role, so no separate registry login to manage.
- **Immutable tags, each image tagged with the Git commit ID:** proves
  exactly which code ran on any day (traceability, supporting reliability).
- **Scan on push (basic scanning, no cost):** every image checked for known
  vulnerabilities.
- **Lifecycle policy:** untagged images removed after 1 day; only the 10
  most recent kept (enough to roll back). Storage $0.10/GB-month.
- References: https://docs.aws.amazon.com/AmazonECR/latest/userguide/what-is-ecr.html,
  https://aws.amazon.com/ecr/pricing/,
  https://docs.aws.amazon.com/AmazonECR/latest/userguide/lifecycle_policy_examples.html

## 5.7 Decision: secrets management

- **SSM Parameter Store, SecureString, Standard tier, AWS-managed KMS key.**
- **Known deviation:** AWS recommends Secrets Manager for database
  credentials and API keys, mainly for automatic rotation and cross-region
  replication. Not chosen: we do not own the Supabase database or bootcamp
  credentials, so rotation is not possible; Standard parameters have no
  charge; consistent with the bootcamp's own use of SSM.
- **Secrets never enter Terraform state:** Terraform creates each parameter
  with a placeholder and `ignore_changes = [value]`; real values are set
  with the AWS CLI. Marking values `sensitive` would only hide them from
  output; they would still be stored in plain text in state.
- **Naming:** `/cdebite/<source>/<item>`, so IAM can grant `/cdebite/*`.
- **Known deviation:** Airbyte reads the bootcamp bucket with that account's
  access keys (we cannot create a cross-account role in their account).
- References: 
  https://docs.aws.amazon.com/systems-manager/latest/userguide/what-is-a-parameter.html,
  https://aws.amazon.com/systems-manager/pricing/,
  https://developer.hashicorp.com/terraform/language/style


## 5.8 Decision: network layout

- **VPC 10.0.0.0/16** with room for growth; one public subnet
  (10.0.1.0/24, AZ a) for the EC2 instance; **three private subnets**
  (10.0.11–13.0/24, AZs a, b, c) for Redshift Serverless.
- **Three private subnets, not two:** AWS documentation conflicts (one page
  requires two AZs without Enhanced VPC Routing; the getting-started guide
  requires three). Subnets have no cost, so three satisfies both and allows
  Enhanced VPC Routing later.
- **Public vs private is defined by routing:** the public route table sends
  0.0.0.0/0 to the internet gateway; the private route table has only the
  local route.
- **S3 gateway endpoint** on both route tables: S3 traffic stays on AWS's
  network, at no additional charge.
- **Security groups:** pipeline — no inbound, all outbound; warehouse —
  port 5439 only from the pipeline security group (referenced by group,
  not IP, so it survives instance restarts).
- References:
  https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html,
  https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-usage-considerations.html,
  https://docs.aws.amazon.com/redshift/latest/gsg/new-user-serverless.html,
  https://docs.aws.amazon.com/redshift/latest/mgmt/rs-security-group-public-private.html