# Architecture

Two views of the same platform, for two audiences.

## Lifecycle view: what happens to the data

```mermaid
flowchart LR
  subgraph GEN["1 Generation"]
    PG[("Supabase PostgreSQL<br/>6 tables")]
    S3B[("Bootcamp S3<br/>events, GPS pings")]
    GS["Google Sheets x4"]
  end
  subgraph ING["2 Ingestion"]
    AB["Airbyte<br/>append-only syncs"]
  end
  subgraph STO["3 Storage"]
    RAW[("S3 raw layer<br/>Parquet, append-only")]
    RS[("Redshift Serverless")]
  end
  subgraph TRF["4 Transformation (dbt)"]
    STG["staging<br/>clean + dedup"] --> INT["intermediate<br/>joins + rules"] --> MRT["marts<br/>facts + dimensions"]
  end
  subgraph SRV["5 Serving"]
    FIN["Finance: order profitability"]
    OPS["Operations: delivery delays"]
    MKT["Marketing: promos + funnel"]
  end
  PG --> AB
  S3B --> AB
  GS --> AB
  AB --> RAW -->|COPY| RS --> STG
  MRT --> FIN
  MRT --> OPS
  MRT --> MKT
  ORC{{"Orchestration: Airflow DAG + EventBridge start/stop"}} -.-> AB
  ORC -.-> STG
```

**Undercurrents (apply to every stage)**

| Undercurrent | How it is applied |
|---|---|
| Security | IAM least privilege; no inbound access to EC2; Session Manager; secrets in SSM; PII dropped in models |
| Data management | Append-only raw; dedup in staging; dbt tests and reconciliation (reliability) |
| DataOps | GitHub Actions CI (lint) and CD (build, push to ECR); SNS failure alerts |
| Data architecture | All infrastructure in Terraform; remote state in S3; decision log |
| Software engineering | Docker image; Git; pinned versions (provider lock file) |

## Infrastructure view: where it runs and how it is secured

Arrows show data flow. Every connection is started by the EC2 instance (outbound only).

```mermaid
flowchart LR
  subgraph BOOT["Bootcamp AWS account"]
    SRC[("S3 cde-capstone-project")]
    SSMB["SSM: Supabase credentials"]
  end
  subgraph NET["Public internet"]
    SUPA[("Supabase PostgreSQL")]
    GSH["Google Sheets API"]
    GH["GitHub Actions"]
  end
  subgraph ACC["My AWS account - eu-central-1"]
    subgraph VPC["VPC 10.0.0.0/16"]
      IGW["Internet gateway"]
      subgraph PUB["Public subnet AZ a - SG: no inbound"]
        EC2["EC2 t3.xlarge<br/>Airflow + dbt + Airbyte"]
      end
      subgraph PRIV["Private subnets AZ a/b/c - SG: 5439 from EC2 only"]
        RSW[("Redshift Serverless")]
      end
      S3E["S3 gateway endpoint"]
    end
    RAWB[("S3 raw bucket")]
    STATE[("S3 Terraform state")]
    ECR["ECR repository"]
    SSM["SSM Parameter Store"]
    EVB["EventBridge Scheduler"]
    DLM["Data Lifecycle Manager"]
    SNS["SNS failure alerts"]
  end
  SUPA --> IGW --> EC2
  GSH --> IGW
  SRC -->|via S3 endpoint| EC2
  EC2 --> S3E --> RAWB
  RAWB -->|COPY| RSW
  EC2 -->|dbt, port 5439| RSW
  GH -->|push image| ECR --> EC2
  SSM --> EC2
  EVB -->|start / stop| EC2
  DLM -.->|daily snapshot| EC2
  EC2 --> SNS
```

Each component maps to a decision in [decisions.md](decisions.md).

