import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { spawn } from "node:child_process";
import { ConflictError, DurableStore } from "./store.js";
import { FakeSalesforceServer } from "./fake-salesforce.js";
import {
  startWebhookServer,
  drainOutboxOnce,
  runReconciliationSweep,
  TokenBucket,
} from "./sync-service.js";

const DB_PATH = path.resolve("data/demo-db.json");
if (fs.existsSync(DB_PATH)) fs.unlinkSync(DB_PATH);

const DEMO_SF_CAP_RPS = 5;
const DEMO_WORKER_RPS = 4;
const WEBHOOK_SECRET = "test-webhook-secret";

async function main(): Promise<void> {
  const store = new DurableStore(DB_PATH);
  const sf = new FakeSalesforceServer(DEMO_SF_CAP_RPS);
  const sfUrl = await sf.start();
  const webhook = await startWebhookServer(store, WEBHOOK_SECRET);
  sf.webhookUrl = webhook.url;
  sf.webhookSecret = WEBHOOK_SECRET;
  const bucket = new TokenBucket(DEMO_WORKER_RPS);

  console.log(
    `Fake Salesforce listening at ${sfUrl} (cap: ${DEMO_SF_CAP_RPS} req/s, worker target: ${DEMO_WORKER_RPS} req/s)`
  );
  console.log(`Portal Webhook Endpoint listening at ${webhook.url}\n`);

  // 0. Webhook authentication check (401 on missing/bad secret)
  const rUnauth = await fetch(webhook.url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ eventId: "evt_bad" }),
  });
  assert.equal(rUnauth.status, 401);
  console.log("[PASS] 0. Webhook auth: unauthenticated request rejected with 401");

  // 1. Different-field merge + Customer->Contact inbound resolution
  const r1 = await fetch(webhook.url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "x-webhook-secret": WEBHOOK_SECRET,
    },
    body: JSON.stringify({
      eventId: "evt_1001",
      recordId: "0031A00000Abc",
      objectType: "Contact",
      customerSalesforceId: "001SF_CUST_A",
      occurredAt: "2026-11-02T11:30:04.000Z",
      changedBy: "sales.user@client.example",
      changedFields: { fullName: "Asha Mehta", phone: "+919876543210" },
    }),
  });
  assert.deepEqual(await r1.json(), { status: "applied" });

  let db = store.load();
  const contact = Object.values(db.contacts)[0];
  assert.ok(contact, "Contact should be created from webhook");
  assert.equal(db.customers[contact.customerId]?.salesforceId, "001SF_CUST_A");

  store.portalEditContact({
    recordId: contact.id,
    editedBy: "finance.user@client.example",
    changedFields: { city: "Noida" },
    expectedRowVersion: contact.rowVersion,
    occurredAt: "2026-11-02T11:30:10.000Z",
  });

  // Optimistic lock conflict (409) when saving with stale rowVersion
  assert.throws(
    () =>
      store.portalEditContact({
        recordId: contact.id,
        editedBy: "finance2.user@client.example",
        changedFields: { city: "Delhi" },
        expectedRowVersion: 1, // stale
      }),
    ConflictError
  );

  const r2 = await fetch(webhook.url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "x-webhook-secret": WEBHOOK_SECRET,
    },
    body: JSON.stringify({
      eventId: "evt_1002",
      recordId: "0031A00000Abc",
      objectType: "Contact",
      occurredAt: "2026-11-02T11:30:15.000Z",
      changedBy: "sales.user@client.example",
      changedFields: { phone: "+919999999999" },
    }),
  });
  assert.deepEqual(await r2.json(), { status: "applied" });

  db = store.load();
  assert.equal(db.contacts[contact.id].phone, "+919999999999");
  assert.equal(db.contacts[contact.id].city, "Noida");
  console.log("[PASS] 1. Different-field merge + 409 optimistic lock + parent Customer resolution");

  // 2. Duplicate webhook
  const historyBeforeDup = db.fieldHistory.length;
  const rDup = await fetch(webhook.url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "x-webhook-secret": WEBHOOK_SECRET,
    },
    body: JSON.stringify({
      eventId: "evt_1002",
      recordId: "0031A00000Abc",
      objectType: "Contact",
      occurredAt: "2026-11-02T11:30:15.000Z",
      changedBy: "sales.user@client.example",
      changedFields: { phone: "+919999999999" },
    }),
  });
  assert.deepEqual(await rDup.json(), { status: "duplicate" });
  assert.equal(store.load().fieldHistory.length, historyBeforeDup);
  console.log("[PASS] 2. Duplicate webhook: evt_1002 ignored idempotently");

  // 3. Out-of-order webhook + equal-ms tie-breaker (prt_ > evt_)
  const rOld = await fetch(webhook.url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "x-webhook-secret": WEBHOOK_SECRET,
    },
    body: JSON.stringify({
      eventId: "evt_1003_late",
      recordId: "0031A00000Abc",
      objectType: "Contact",
      occurredAt: "2026-11-02T11:30:08.000Z",
      changedBy: "sales.user@client.example",
      changedFields: { phone: "+910000000000" },
    }),
  });
  assert.deepEqual(await rOld.json(), { status: "applied" });
  db = store.load();
  assert.equal(db.contacts[contact.id].phone, "+919999999999");
  assert.equal(db.fieldHistory[db.fieldHistory.length - 1].applied, false);

  // Equal-ms tie-breaker: city was set at 11:30:10.000Z by prt_...; evt_ at exact same ms must lose
  await fetch(webhook.url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "x-webhook-secret": WEBHOOK_SECRET,
    },
    body: JSON.stringify({
      eventId: "evt_tie_01",
      recordId: "0031A00000Abc",
      objectType: "Contact",
      occurredAt: "2026-11-02T11:30:10.000Z",
      changedBy: "sales.user@client.example",
      changedFields: { city: "Mumbai" },
    }),
  });
  assert.equal(store.load().contacts[contact.id].city, "Noida");
  console.log("[PASS] 3. Out-of-order & equal-ms tie-breaker (prt_ > evt_): stale/tie rejected, history kept");

  // 4. Sync loop prevention + 429 global pause + 4xx DEAD
  const outboxBefore = store.load().syncOutbox.length;
  await drainOutboxOnce(store, sfUrl, bucket);
  await new Promise((r) => setTimeout(r, 150));
  assert.equal(store.load().syncOutbox.length, outboxBefore);

  // Test 4xx -> DEAD
  store.portalEditContact({
    recordId: contact.id,
    editedBy: "finance.user@client.example",
    changedFields: { city: "INVALID_400" },
  });
  await drainOutboxOnce(store, sfUrl, bucket);
  const deadJobs = store.load().syncOutbox.filter((j) => j.status === "DEAD");
  assert.equal(deadJobs.length, 1);

  // Test 429 Retry-After global pause
  sf.force429Remaining = 1;
  store.portalEditContact({
    recordId: contact.id,
    editedBy: "finance.user@client.example",
    changedFields: { city: "Noida" },
  });
  const res429 = await drainOutboxOnce(store, sfUrl, bucket);
  assert.equal(res429.failed, 1);
  await new Promise((r) => setTimeout(r, 1050));
  const resAfter429 = await drainOutboxOnce(store, sfUrl, bucket);
  assert.equal(resAfter429.processed, 1);
  console.log("[PASS] 4. Loop prevention + 4xx DEAD + 429 global Retry-After pause");

  // 5. Customer -> Contact CREATE dependency gate
  const { customer: newCust, job: custJob } = store.portalCreateCustomer({
    name: "Acme Corp",
    status: "Active",
    ownerEmail: "cs@client.example",
  });
  const { contact: newContact } = store.portalCreateContact({
    customerId: newCust.id,
    fullName: "Ravi Kumar",
    ownerEmail: "cs@client.example",
  });
  // Temporarily defer Customer CREATE so Contact CREATE runs first and must be gated
  store.markOutboxRetry(custJob.id, 60_000);
  await drainOutboxOnce(store, sfUrl, bucket);
  db = store.load();
  assert.equal(db.contacts[newContact.id].salesforceId, null, "Contact must wait for parent Customer");
  // Now make Customer CREATE ready and drain both
  store.markOutboxRetry(custJob.id, 0);
  await drainOutboxOnce(store, sfUrl, bucket);
  await new Promise((r) => setTimeout(r, 250));
  await drainOutboxOnce(store, sfUrl, bucket);
  db = store.load();
  assert.ok(db.customers[newCust.id].salesforceId, "Customer must get salesforceId");
  assert.ok(db.contacts[newContact.id].salesforceId, "Contact synced after Customer");
  console.log("[PASS] 5. Create dependency gate: Contact gated until parent Customer synced");

  // 6. Outage + process crash/restart + rate-limit enforcement + reconciliation sweep
  sf.isDown = true;
  sf.rateLimit429Count = 0;
  const burstCount = 10;
  for (let i = 1; i <= burstCount; i++) {
    store.portalEditContact({
      recordId: contact.id,
      editedBy: "finance.user@client.example",
      changedFields: { city: `City-${i}` },
    });
  }

  const tsxBin = path.resolve("node_modules/.bin/tsx");
  const w1 = spawn(tsxBin, ["src/worker-process.ts", DB_PATH, sfUrl, String(DEMO_WORKER_RPS)], {
    detached: true,
  });
  await new Promise((r) => setTimeout(r, 500));
  process.kill(-w1.pid!, "SIGKILL");
  await new Promise((r) => w1.once("exit", r));

  const pendingAfterCrash = store
    .load()
    .syncOutbox.filter((j) => j.status === "PENDING").length;
  assert.equal(pendingAfterCrash, burstCount);

  sf.isDown = false;
  sf.missedRecords.push({
    salesforceId: "0031A00000Abc",
    objectType: "Contact",
    lastModifiedDate: "2026-12-02T08:00:00.000Z",
    lastModifiedBy: "sales.user@client.example",
    fields: { phone: "+918888888888" },
  });

  const tStart = Date.now();
  const w2 = spawn(tsxBin, ["src/worker-process.ts", DB_PATH, sfUrl, String(DEMO_WORKER_RPS)], {
    detached: true,
  });

  while (true) {
    const remaining = store
      .load()
      .syncOutbox.filter((j) => j.status === "PENDING" || j.status === "IN_FLIGHT").length;
    if (remaining === 0) break;
    await new Promise((r) => setTimeout(r, 100));
  }
  const elapsedMs = Date.now() - tStart;
  process.kill(-w2.pid!, "SIGKILL");
  await new Promise((r) => w2.once("exit", r));

  const reconciled = await runReconciliationSweep(
    store,
    sfUrl,
    bucket,
    "2026-12-02T02:00:00.000Z"
  );
  assert.equal(reconciled, 1);
  assert.equal(store.load().contacts[contact.id].phone, "+918888888888");
  assert.equal(sf.rateLimit429Count, 0);
  assert.ok(elapsedMs >= 1500, `Expected >= 1500ms, got ${elapsedMs}ms`);
  console.log(
    `[PASS] 6. Outage + restart + rate limit + reconciliation sweep: ${burstCount} jobs drained in ${elapsedMs}ms with 0 HTTP 429s`
  );

  await webhook.close();
  await sf.stop();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
