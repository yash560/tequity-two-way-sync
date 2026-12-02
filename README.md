# Two-Way Sync of Customer and Contact Records (Tequity Round 1)

This repository contains the architecture design document and an optional Node.js (TypeScript) verification demo for bidirectional synchronization between Salesforce CRM and the Tequity Operations Portal (PostgreSQL).

## Deliverables

1. **[DESIGN.md](./DESIGN.md)**: Complete system design covering assumptions, open questions, system boundaries, risk-ordered subproblems, Postgres data model, inbound/outbound flows, conflict resolution, deduplication, out-of-order handling, loop prevention, 6-hour outage drain arithmetic, and operational alerting.
2. **TypeScript Demo (`src/`)**: Executable Node.js 20+ prototype using a fake Salesforce HTTP server and atomic disk-backed persistence (`data/demo-db.json`) to verify:
   - Duplicate webhook idempotency
   - Out-of-order webhook rejection (per-field LWW)
   - Sync-loop suppression (echoed portal writes are not re-queued)
   - Outbox persistence across process restart during a simulated Salesforce outage
   - Rate-limit enforcement under the configured requests/second cap

## Quick Start (Demo)

```bash
npm install
npm run demo
```
