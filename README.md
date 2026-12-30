## Architecture

The platform follows the data engineering lifecycle (generation → ingestion →
storage → transformation → serving), with the undercurrents applied
throughout. See [docs/architecture.md](docs/architecture.md) for the lifecycle
and infrastructure diagrams, and [docs/decisions.md](docs/decisions.md) for
the reasoning, trade-offs and references behind every component.

Project brief: https://github.com/coredataengineers/CDE-Capstone-Project-Cohort-3

## Airbyte connections

All connections: schedule **Manual** (Airflow triggers syncs from M6),
destination **GCS lake raw** (`gs://cdebite-lake-raw-josephine2468/airbyte/`),
Parquet with Snappy compression, custom namespace per source system.

| Source | Namespace | Stream prefix | Sync mode | Records (first sync, 30 Dec 2026) |
|---|---|---|---|---|
| Google Sheet: restaurant_commission_contracts | `google_sheets` | `restaurant_commission_contracts_` | Full Refresh \| Append | 240 |
| Google Sheet: courier_shifts_incentives | `google_sheets` | `courier_shifts_incentives_` | Full Refresh \| Append | 3,472 |
| Google Sheet: promos | `google_sheets` | `promos_` | Full Refresh \| Append | 5 |
| Google Sheet: refunds | `google_sheets` | `refunds_` | Full Refresh \| Append | 662 |