# Archived: AWS design

This folder holds my original AWS design: decisions (`decisions.md`), architecture diagrams (`architecture.md`) and Terraform code (`terraform/`). It was never deployed.

## Why it was archived
In December 2026, AWS suspended my new account pending identity verification. The support case was not resolved in time for the capstone deadline, so I moved the platform to Google Cloud (see DEC-M0 in [docs/decisions.md](../../docs/decisions.md)).

## What carried over
The data analysis (DEC-001, 4.2), the ingestion tool choice (5.3) and the load strategy (5.4) are cloud-independent and continue in the main decision log. The last commit of the AWS design is tagged `aws-design-final`.