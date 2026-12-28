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
