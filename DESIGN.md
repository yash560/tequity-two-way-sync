# Two-Way Sync of Customer and Contact Records

**Author:** Yash Jain  
**Exercise:** Tequity Round 1 System Design  
**Target Scale:** 5,000,000 records (Customers + Contacts), 30s steady-state SLA, 100 req/s Salesforce API cap, 6-hour outage resilience.

---

## 1. Assumptions & Open Questions

Before locking the architecture, the following gaps in the brief are closed with explicit assumptions. Each lists what changes if the real answer goes the other way.

1. **Peak and quiet edit rates**
   - *Assumption:* Peak sustained edit rate is **20 edits/sec** across both systems (**10 edits/sec** from Portal users, **10 edits/sec** from Salesforce users). Quiet hours average **1 edit/sec**.
   - *What changes if higher:* If peak portal edits exceed ~70 edits/sec sustained, a 1:1 per-edit Salesforce API call cannot keep up with the 100 req/s cap. We would have to coalesce multiple edits per record in the outbox or switch to Salesforce Composite/Bulk APIs.

2. **Webhook payload scope (delta vs. full record)**
   - *Assumption:* A webhook carries **changed fields only** (`changedFields`), matching the sample payload.
   - *What changes if full record:* If Salesforce sends the entire record on every webhook without per-field timestamps, we cannot blindly overwrite all fields (doing so would clobber newer portal edits). We would diff incoming fields against our current Postgres row and only apply fields that actually changed, or require Salesforce to include per-field `lastModifiedAt` timestamps.

3. **Missed webhooks during a 6-hour Salesforce outage**
   - *Assumption:* Webhooks Salesforce attempted to send while unreachable for 6 hours **may be permanently lost** (webhook retry windows expire). Therefore, we assume Salesforce exposes a `LastModifiedDate` query/polling endpoint (`GET /services/data/vXX.0/query/?q=...`) for a post-outage reconciliation sweep.
   - *What changes if webhooks are guaranteed to replay:* If Salesforce queues and replays all missed webhooks for >6 hours, the reconciliation sweep becomes a lightweight verification job rather than a required recovery path.

4. **Concurrent portal edits to the same field**
   - *Assumption:* The portal uses **optimistic concurrency control** (`row_version` check on save). If Finance User B tries to save a stale form after Finance User A already saved, the portal returns `409 Conflict` and shows User A's new value so User B can intentionally confirm or merge.
   - *What changes if blind last-save-wins:* If the portal allows blind overwrites without version checks, User B's save still stamps a newer server timestamp, records both edits in `field_history`, and sends User B's value to Salesforce.

5. **Timestamp and actor on a portal edit**
   - *Assumption:* Client clocks are untrusted. The portal backend stamps `occurred_at = NOW()` (UTC) at request receipt and derives `edited_by` from the authenticated server session.
   - *What changes if offline-first clients:* If portal users could edit offline, we would accept a client-generated timestamp bounded by a strict clock-skew window (e.g., max 5 minutes in the future).

6. **Integration User identity in Salesforce (additional question)**
   - *Question:* Can we provision a dedicated Salesforce Integration User (e.g., `sync-bot@tequity.tech`) for all portal-originated API writes?
   - *Assumption:* Yes. This lets our webhook handler identify and drop our own echoed updates in O(1) time.
   - *What changes if not:* If Salesforce forces us to use a shared human admin account, we would fall back to an outbound echo-suppression cache (storing `(record_id, field, value_hash, expires_at)` for 60s) and accept the edge case where a human using that same account changes a field to the exact same value within 60s.

7. **Create dependency: Contact referencing a newly created Customer (additional question)**
   - *Question:* Can a portal user create a new Customer and a new Contact under that Customer in the same minute before Salesforce has assigned a `salesforce_id` to the Customer?
   - *Assumption:* Yes. The portal assigns internal UUIDs immediately and the Sync Worker resolves the parent Customer's `salesforce_id` before sending the child Contact create.

---

## 2. Systems, Network Boundary & Interfaces

```text
Sales User                          Finance / CS User
    |                                       |
    | HTTPS (Salesforce UI)                 | HTTPS (Portal UI)
    v                                       v
+-------------------+               +-------------------+
|  Salesforce CRM   |               |  Tequity Portal   |
| (External SaaS)   |               |   (Web / API)     |
+-------------------+               +-------------------+
    |           ^                           |
    | (A)       | (B)                       | SQL (TX: data + history + outbox)
    | HTTPS     | HTTPS                     v
    | Webhook   | Record API        +-------------------+
    | (outside  | (100 req/s cap)   |    PostgreSQL     |
    |  cap)     |                   |   (5M records)    |
    v           |                   +-------------------+
+-------------------+                       ^
| Portal Webhook    |                       | SQL (FOR UPDATE SKIP LOCKED)
|    Endpoint       |-----------------------+
+-------------------+                       |
                                    +-------------------+
                                    | Portal Sync Worker|
                                    +-------------------+
```

### Network Boundary & Interfaces
- **Boundary:** Everything inside the dashed trust boundary (Portal Web API, Portal Webhook Endpoint, Portal Sync Worker, PostgreSQL) runs in our VPC. Salesforce sits across the public internet behind TLS (HTTPS).
- **Two separate services (Webhook Endpoint vs. Sync Worker):**
  - **Webhook Endpoint:** Stateless HTTP service behind a load balancer. It validates the webhook signature, runs a single Postgres transaction, and returns `200 OK` in <50ms. It never calls Salesforce synchronously.
  - **Sync Worker:** Dedicated background worker(s) polling `sync_outbox` in Postgres. Separating it from the Webhook Endpoint isolates outbound rate-limiting (100 req/s cap) and 6-hour outage backpressure from inbound webhook ingestion.
  - **What crosses the boundary between them:** Only durable Postgres rows (`sync_outbox` and `field_state`). There is no in-memory queue between services.

---

## 3. Subproblems in Build Order (Risk-First)

1. **Canonical Identity & Per-Field State + History Schema (Postgres):** Highest risk is data corruption or losing audit history at 5M records. Lock the schema and indexes first.
2. **Inbound Idempotency, Out-of-Order Protection & Loop Suppression:** Webhooks are unreliable (duplicates, reordering, echoes). Getting the state machine right prevents infinite loops and silent overwrites.
3. **Durable Transactional Outbox & Rate-Limited Sync Worker:** Ensures zero lost portal edits across a 6-hour Salesforce outage and strict adherence to the 100 req/s cap.
4. **Create Dependency Ordering (Customer before Contact):** Prevents foreign-key failures when creating a Contact whose parent Customer is still in the outbox.
5. **Post-Outage Reconciliation Sweep:** Closes the gap for webhooks dropped by Salesforce during extended downtime.

---

## 4. The Data We Store (PostgreSQL)

At **5 million records** (e.g., 1M Customers + 4M Contacts), every table is indexed on primary/foreign keys and `salesforce_id`.

```sql
-- 1. Core business tables
CREATE TABLE customers (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    salesforce_id   TEXT UNIQUE,           -- NULL until synced to SF
    name            TEXT NOT NULL,
    status          TEXT NOT NULL,
    owner_email     TEXT NOT NULL,
    row_version     INT NOT NULL DEFAULT 1,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE contacts (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    salesforce_id   TEXT UNIQUE,
    customer_id     UUID NOT NULL REFERENCES customers(id),
    full_name       TEXT NOT NULL,
    phone           TEXT,
    email           TEXT,
    city            TEXT,
    owner_email     TEXT NOT NULL,
    row_version     INT NOT NULL DEFAULT 1,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Per-field concurrency state (enforces field-level LWW)
-- ~5M * ~5 fields = ~25M rows; compact & indexed on (object_type, record_id, field_name)
CREATE TABLE field_state (
    object_type      TEXT NOT NULL,         -- 'Customer' | 'Contact'
    record_id        UUID NOT NULL,
    field_name       TEXT NOT NULL,
    last_occurred_at TIMESTAMPTZ NOT NULL,
    last_event_id    TEXT NOT NULL,         -- tie-breaker for equal timestamps
    last_source      TEXT NOT NULL,         -- 'salesforce' | 'portal'
    PRIMARY KEY (object_type, record_id, field_name)
);

-- 3. Immutable audit history (append-only, partitioned monthly by occurred_at)
CREATE TABLE field_history (
    id              BIGSERIAL,
    object_type     TEXT NOT NULL,
    record_id       UUID NOT NULL,
    field_name      TEXT NOT NULL,
    old_value       TEXT,
    new_value       TEXT,
    changed_by      TEXT NOT NULL,
    source          TEXT NOT NULL,          -- 'salesforce' | 'portal'
    occurred_at     TIMESTAMPTZ NOT NULL,
    applied         BOOLEAN NOT NULL,       -- FALSE if rejected as stale/out-of-order
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, occurred_at)
) PARTITION BY RANGE (occurred_at);

-- 4. Inbound webhook deduplication log (7-day rolling retention)
CREATE TABLE inbound_events (
    event_id        TEXT PRIMARY KEY,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. Durable outbound queue (Transactional Outbox)
CREATE TABLE sync_outbox (
    id              BIGSERIAL PRIMARY KEY,
    object_type     TEXT NOT NULL,          -- 'Customer' | 'Contact'
    record_id       UUID NOT NULL,
    operation       TEXT NOT NULL,          -- 'CREATE' | 'UPDATE'
    payload         JSONB NOT NULL,         -- changed fields + occurred_at + edited_by
    status          TEXT NOT NULL DEFAULT 'PENDING', -- 'PENDING' | 'IN_FLIGHT' | 'DONE' | 'DEAD'
    attempts        INT NOT NULL DEFAULT 0,
    next_retry_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_outbox_ready ON sync_outbox (next_retry_at, id)
    WHERE status = 'PENDING';
```

---

## 5. The Inbound Path (Webhook to Postgres)

1. **Authenticate:** Verify Salesforce webhook HMAC signature (or mTLS/shared token). Reject invalid requests with `401`.
2. **Loop Check:** If `changedBy == 'sync-bot@tequity.tech'` (our Integration User), return `200 OK` immediately without touching the database.
3. **Begin Postgres Transaction:**
   - **Deduplicate:** `INSERT INTO inbound_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING`. If 0 rows inserted, commit and return `200 OK` (duplicate webhook).
   - **Resolve Record:** Look up `record_id` by `salesforce_id` (for `UPDATE`), or generate a new `UUID` (for `CREATE`).
   - **Per-Field LWW Check:** For each `(field, new_value)` in `changedFields`:
     - Lock or upsert `field_state` for `(object_type, record_id, field)`.
     - Compare `(occurredAt, eventId)` against `(last_occurred_at, last_event_id)`.
     - **If newer:** Update the column on `customers`/`contacts`, update `field_state`, and append to `field_history` with `applied = TRUE`.
     - **If older or equal:** Do **not** overwrite the column; append to `field_history` with `applied = FALSE` so the historical fact is still preserved.
   - **Never Enqueue Outbox:** Inbound changes are never written to `sync_outbox`.
4. **Commit & Ack:** Return `200 OK`.

---

## 6. The Outbound Path (Portal Edit to Salesforce)

1. **Portal Save:**
   - Backend stamps `occurred_at = NOW()` (UTC) and `edited_by = session.user_email`.
   - In **one Postgres transaction**:
     - Check `row_version` (optimistic lock; return `409` on mismatch).
     - Update `customers` or `contacts` (increment `row_version`).
     - Update `field_state` for each edited field (`last_occurred_at = occurred_at`, `last_source = 'portal'`).
     - Append each edited field to `field_history` (`applied = TRUE`).
     - Insert a row into `sync_outbox` (`status = 'PENDING'`).
2. **Sync Worker Execution:**
   - Worker polls `sync_outbox` using `SELECT ... FROM sync_outbox WHERE status = 'PENDING' AND next_retry_at <= NOW() ORDER BY id LIMIT 50 FOR UPDATE SKIP LOCKED`.
   - **Dependency Gate:** If `object_type = 'Contact'` and `operation = 'CREATE'`, check that its parent `customer_id` already has a non-null `salesforce_id`. If not, defer (`next_retry_at = NOW() + 2s`).
   - **Rate Limiter:** Acquire 1 token from a distributed/shared token bucket capped at **70 req/s** (burst 100) before making the HTTPS call.
   - **Call Salesforce Record API:** Authenticate as `sync-bot@tequity.tech`.
     - `CREATE` -> `POST /services/data/vXX.0/sobjects/{Type}/` -> store returned `salesforce_id` on local record, mark outbox `DONE`.
     - `UPDATE` -> `PATCH /services/data/vXX.0/sobjects/{Type}/{salesforce_id}` -> mark outbox `DONE`.
   - **Error Handling:**
     - `429 Too Many Requests`: Honor `Retry-After` header, pause token bucket globally for the wait window, requeue as `PENDING`.
     - `5xx` or network timeout: Exponential backoff (`min(60s, 2^attempts)` + jitter), increment `attempts`, keep `PENDING`.
     - `4xx` validation error (non-429): Mark `DEAD` after 1 attempt and alert on-call (human data fix needed).

---

## 7. Conflict Rule (When Both Sides Change the Same Record)

- **Different fields:** Because `field_state` tracks `last_occurred_at` **per field** (not per record), a Salesforce edit to `phone` and a Portal edit to `city` touch disjoint rows in `field_state`. Both updates succeed and survive on both systems.
- **Same field:** We apply **Field-Level Last-Write-Wins (LWW)** using `occurred_at` (UTC).
  - If timestamps are identical to the millisecond, tie-break deterministically on `(occurred_at, event_id)` where portal edits generate synthetic `event_id`s prefixed `prt_` and Salesforce `evt_` (lexicographical order ensures both sides agree).
  - **History is never dropped:** Even if an edit loses LWW (`applied = FALSE`), it is still written to `field_history` with its `old_value`, `new_value`, `changed_by`, and `occurred_at`.

---

## 8. Duplicate Webhooks & Out-of-Order Webhooks

- **Duplicate webhook:** Caught at the start of the inbound transaction via `PRIMARY KEY (event_id)` on `inbound_events`. If `event_id` already exists, the handler immediately commits a no-op and returns `200 OK`.
- **Older webhook arriving after a newer one:** Suppose `phone` was updated at `11:30:10Z` (either by Salesforce or Portal), and an older webhook with `occurredAt = 11:30:04Z` arrives late. Because `11:30:04Z < field_state.last_occurred_at (11:30:10Z)`, the inbound handler **does not overwrite** `contacts.phone`. It records the late event in `field_history` with `applied = FALSE` and returns `200 OK`.

---

## 9. Sync Loop Prevention

1. **Primary Rule (Integration User Exclusion):** All outbound calls from the Sync Worker authenticate as `sync-bot@tequity.tech`. When Salesforce fires a webhook back to us for that write, `changedBy == 'sync-bot@tequity.tech'`. Our Webhook Endpoint drops it immediately with `200 OK`.
2. **Structural Rule (No Inbound-to-Outbox Path):** The Webhook Endpoint has **no code path** that inserts into `sync_outbox`. Only user-facing Portal API endpoints write to `sync_outbox`. Even if a rogue webhook bypassed the Integration User check, it can update Postgres at most once and will never trigger an outbound call to Salesforce.

---

## 10. The 6-Hour Outage: Disk, Drain & Arithmetic

### What Is on Disk
- Every portal edit during the 6-hour Salesforce outage is committed to `sync_outbox` in PostgreSQL (backed by WAL + persistent EBS/NVMe volume). If the Sync Worker or Portal process restarts, `PENDING` rows remain untouched on disk and resume automatically on startup.
- **Outbox size:** At 10 portal edits/sec for 6 hours (`21,600 seconds`), we accumulate **216,000 rows**. At ~500 bytes/row (including index overhead), that is **~108 MB** of disk space, easily handled by Postgres.

### How We Drain It
- When Salesforce recovers, the Sync Worker drains `sync_outbox` in FIFO order (`ORDER BY id`) using `FOR UPDATE SKIP LOCKED` under a **70 req/s** token-bucket cap (leaving **30 req/s headroom** below the 100 req/s hard limit for live post-outage edits and retries).
- Simultaneously, a one-time **Reconciliation Sweep** queries Salesforce for records with `LastModifiedDate >= outage_start - 5m` to recover any webhooks Salesforce dropped during the 6 hours, feeding them through the exact same per-field LWW logic.

### Minutes of Arithmetic
- **Assumed peak portal edit rate:** $10 \text{ edits/sec}$
- **Outage duration:** $6 \text{ hours} = 6 \times 3600 = 21,600 \text{ seconds}$
- **Total queued outbound calls:**
  $$10 \text{ edits/sec} \times 21,600 \text{ sec} = 216,000 \text{ requests}$$
- **Sustained drain rate (with 30% safety headroom below 100 req/s cap):** $70 \text{ req/sec}$
- **Time to drain:**
  $$\frac{216,000 \text{ requests}}{70 \text{ req/sec}} = 3,085.7 \text{ seconds} \approx \mathbf{51.4 \text{ minutes}}$$
*(Note: If new live portal edits continue arriving at 10 edits/sec during recovery, net drain rate is $70 - 10 = 60 \text{ req/sec}$, giving $216,000 / 60 = 3,600 \text{ sec} = \mathbf{60.0 \text{ minutes}}$.)*

---

## 11. Three Numbers to Watch & Alert Thresholds

| Metric | What It Measures | Page / Call On-Call At |
| :--- | :--- | :--- |
| **1. `outbox_oldest_pending_age_sec`** | Age of the oldest `PENDING` row in `sync_outbox` | **> 25 seconds** (approaching the 30s SLA) during normal operation, or **> 65 minutes** post-outage |
| **2. `salesforce_api_error_rate_pct`** | Percentage of outbound Salesforce calls returning `429` or `5xx` | **> 5%** over a rolling 2-minute window (indicates rate-limit breach or SF outage) |
| **3. `sync_outbox_dead_count`** | Rows moved to `DEAD` status (permanent `4xx` rejection) | **>= 1 row** (a record failed validation and requires human intervention) |

---

## 12. Out of Scope for This Weekend

- Record **deletes / tombstones** and GDPR hard-deletes.
- Salesforce OAuth login screens and Portal UI forms.
- Multi-region active-active deployment.
- Load testing against a live Salesforce production or sandbox org (verified instead against a local Fake Salesforce HTTP server).
