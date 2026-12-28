# CDEBite Capstone: Thinking Notes

## Summary of key decisions
*(Detailed reasoning for each decision is in the table sections below.)*

### Ingestion strategy
| Table | Source | Strategy | Reason |
|---|---|---|---|
| couriers | Supabase | Full reload | Small dimension; history not needed (see 4.1) |
| orders | Supabase | *TBD* | |
| restaurant_commission_contracts | Google Sheets | *TBD* | |

### Estimated pipeline cost
*(Filled in at the end from each table's cost note.)*

---

## 1. Method: how I analysed each table

I start from the business problems, not from the tables. If I read a table
without knowing what I need, every column looks fine, and I cannot notice
what is missing.

```
Business problems (4)
   └─► Precise questions each problem asks
         └─► Which source tables hold the answers
               └─► For EACH table:
                     1. Grain: what is one row?
                     2. Columns: ask the column questions
                     3. Load strategy: full or incremental?
                     4. History: do we need it? Where does it live?
                     5. Quality issues found by profiling
                     6. Decision
```

### The column questions
For every column I ask:
1. Is it a key, a measure or an attribute?
2. What does it actually describe, precisely?
3. When is it true: at signup, today, or at the moment of an event?
4. Does the same idea appear in other tables, and do the meanings differ?
5. Which business question needs it, and which version does that question need?
6. Can it change, and do we need the old values?
7. What does profiling show (nulls, casing, formats)?
8. Is it sensitive (personal data)?

---

## 4.1 Table analysis: couriers

### Why I started here
I began with the delivery delays problem, which points to orders,
restaurants and couriers. When I looked at the `couriers` table, I noticed it
has no `updated_at` column. `updated_at` matters because it is how a pipeline
knows which rows changed since the last run. Without it, we can only reload the
whole table, or compare every row with its previous version. That raised a
bigger question: do we even need to know how a courier's details changed?

### Grain
One row represents **one courier registered on the platform**.
Key: `courier_id`.

Couriers is a **dimension table**: it describes who the courier is (name,
phone, registered city, registered vehicle). It grows with the number of
couriers, not with order activity.

### Working through the columns: what does "city" mean?
The delivery delays problem asks *where* delays happen. Several tables have a
`city` column, so I compared what each one actually describes:

| Column | What it describes | Risk if used for delay analysis |
|---|---|---|
| `users.city` | Where the customer signed up | A Lisbon user ordering while visiting Porto is counted as Lisbon |
| `couriers.city` | The courier's base city today | Wrong if the courier moves |
| `restaurants.city` | Where the food was picked up | Restaurants rarely move, and a delivery starts here |
| `courier_shifts_incentives.city` | The city the courier worked in during that shift | Reliable for the shift itself |

A delivery starts at the restaurant, so for "which city did this delivery
happen in", `restaurants.city` is the most reliable choice (see DEC-002).

I asked the same question about `vehicle_type`. `couriers.vehicle_type` is the
vehicle the courier **registered** with. `courier_shifts_incentives.vehicle_type`
is the vehicle **actually used during that shift**. By matching each order to
the shift it falls within (same courier, `placed_at` between shift start and
end), I can tell which vehicle and which city each delivery used.

This gives me the full delivery route:
- **Pickup:** `orders.restaurant_id` → `restaurants.city`
- **Who carried it, how:** `orders.courier_id` + order time → the matching
  shift → `vehicle_type`, shift `city`
- **How long each stage took:** milestone timestamps on `orders`
  (preparation: `preparing_at` → `picked_up_at`; transit: `picked_up_at` →
  `delivered_at`)

### Finding F1
The `city` and `vehicle_type` attributes on the couriers table describe the
courier's *registered* details, not what happened on a delivery. The values
that explain delays are recorded per shift. So keeping the history of these
attributes on the couriers table adds little value, and this shaped the
loading strategy below.

### Observed
No courier changed city or vehicle across 3,472 October shifts. 150 distinct
couriers worked shifts in October 2026 (counted from
`courier_shifts_incentives`; table row count to be confirmed with
`SELECT COUNT(*) FROM couriers`).

### Data security
`full_name` and `phone_number` are personally identifiable information (PII)
under the General Data Protection Regulation. They do not help answer any of
the four business questions.
- **Raw layer (S3):** landed as-is (the brief requires unprocessed raw data),
  so access to the raw bucket is restricted through IAM.
- **Warehouse models:** phone number dropped; name kept only if a business
  user needs it, otherwise dropped. Principle: data minimisation, meaning only
  keep personal data you have a reason to use.

### Data quality issues
*[Placeholder: fill in after profiling the Supabase table.]*

### Load strategy
| Option | Decision |
|---|---|
| **A. Full reload each run** | **Chosen** |
| B. Full snapshot + change detection (Type 2 Slowly Changing Dimension, dbt snapshot `check` strategy) | Not chosen: keeps history we do not need (F1); extra build and test effort |
| C. Load only new couriers by `created_at` | Not chosen: silently misses edits to existing couriers, which is hidden data loss |
| D. Change Data Capture (PostgreSQL logical replication) | Not chosen: needs database settings and replication rights we do not have (read-only credentials), always-on infrastructure (e.g. Debezium + Kafka or AWS Database Migration Service), and risks filling the production database's disk if the reader stops |

### How the chosen strategy works
Each run does two things:
1. **Raw archive (S3):** the full table is extracted and saved as a new
   Parquet file in a folder for that day's date, with load metadata columns
   (`_loaded_at`: when we extracted it; `_source_system`: where it came from).
   Old files are kept, so S3 holds a daily copy of the table.
2. **Warehouse table:** the table is replaced with the latest copy.

This is **idempotent**: if Airflow retries the run, the same day's S3 file is
overwritten and the warehouse table is replaced again, so the result is the
same and no duplicates appear.

### Trade-offs accepted
- No history of courier attributes in the warehouse table (see F1).
- The daily S3 copies build up over time, so storage grows. This is the
  cost of keeping the decision reversible (see cost note).
- Revisit if the business later needs registered-vehicle history.

### Principles applied (adapted from *Fundamentals of Data Engineering*, Chapter 3)
- **Embrace FinOps:** the table is tiny, so reloading costs almost nothing.
- **Make reversible decisions:** daily raw copies stay in S3, so history can
  be rebuilt later if the business needs it.
- **Plan for failure:** a full reload is idempotent, so a retry cannot create
  duplicates.
- **Prioritise security:** PII is restricted in raw and dropped in models.

### Cost note
*Method used for every table, so costs can be added up at the end.*

**File size:** estimated at about 15 KB per daily file (a 150-row test file
with the couriers columns plus `_loaded_at` measured 14,859 bytes).
*[Replace with the real size after the first extract.]*

**Price used:** S3 Standard, Frankfurt (eu-central-1), first 50 TB tier:
$0.0245 per GB per month; write requests $0.0054 per 1,000.

**Storage:**
- One file per day → 365 × 15 KB ≈ 5.4 MB by the end of the year
- Average stored across the year ≈ 2.7 MB = 0.0027 GB
- 0.0027 GB × $0.0245 × 12 months ≈ **$0.0008 a year**

**Requests:** 365 uploads × ($0.0054 ÷ 1,000) ≈ **$0.002 a year**, which is
more than double the storage cost. For many small files, requests cost more
than storage.

**Total:** well under one cent a year.

### Recommendations to CDEBite
- **Capture the delivery address or city (and coordinates) on every order.**
  Orders records no delivery location, so delivery distance and the true
  delivery city cannot be measured directly.
- **Add `updated_at` to the couriers table at the source**, so changes can be
  tracked if history is ever needed.