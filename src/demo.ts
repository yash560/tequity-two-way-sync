import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { spawn } from "node:child_process";
import { DurableStore } from "./store.js";
import { FakeSalesforceServer } from "./fake-salesforce.js";
import { startWebhookServer, drainOutboxOnce, TokenBucket } from "./sync-service.js";

const DB_PATH = path.resolve("data/demo-db.json");
if (fs.existsSync(DB_PATH)) fs.unlinkSync(DB_PATH);

const DEMO_SF_CAP_RPS = 5; // Fake Salesforce hard cap
const DEMO_WORKER_RPS = 4; // Worker paces under the cap (like 70 req/s under 100 req/s)

async function main(): Promise<void> {
  const store = new DurableStore(DB_PATH);
  const sf = new FakeSalesforceServer(DEMO_SF_CAP_RPS);
  const sfUrl = await sf.start();
  const webhook = await startWebhookServer(store);
  sf.webhookUrl = webhook.url;
  const bucket = new TokenBucket(DEMO_WORKER_RPS);

  console.log(`Fake Salesforce listening at ${sfUrl} (cap: ${DEMO_SF_CAP_RPS} req/s, worker target: ${DEMO_WORKER_RPS} req/s)`);
  console.log(`Portal Webhook Endpoint listening at ${webhook.url}\n`);

  // 1. Seed a Contact from Salesforce webhook (different-field merge test)
  const r1 = await fetch(webhook.url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      eventId: "evt_1001",
      recordId: "0031A00000Abc",
      objectType: "Contact",
      occurredAt: "2026-11-02T11:30:04.000Z",
      changedBy: "sales.user@client.example",
      changedFields: { fullName: "Asha Mehta", phone: "+919876543210" },
    }),
  });
  assert.deepEqual(await r1.json(), { status: "applied" });

  let db = store.load();
  const contact = Object.values(db.contacts)[0];
  assert.ok(contact, "Contact should be created from webhook");

  // Finance user edits city on the portal
  store.portalEditContact({
    recordId: contact.id,
    editedBy: "finance.user@client.example",
    changedFields: { city: "Noida" },
    occurredAt: "2026-11-02T11:30:10.000Z",
  });

  // Sales user later updates phone on Salesforce -> city must survive
  const r2 = await fetch(webhook.url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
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
  console.log("[PASS] 1. Different-field merge: SF phone + Portal city both preserved");

  // 2. Duplicate webhook (evt_1002 sent again)
  const historyBeforeDup = db.fieldHistory.length;
  const rDup = await fetch(webhook.url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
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

  // 3. Out-of-order webhook (older occurredAt 11:30:08Z arrives after 11:30:15Z)
  const rOld = await fetch(webhook.url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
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
  assert.equal(db.contacts[contact.id].phone, "+919999999999", "Newer phone must stay");
  const lastHistory = db.fieldHistory[db.fieldHistory.length - 1];
  assert.equal(lastHistory.applied, false, "Stale edit logged with applied=false");
  console.log("[PASS] 3. Out-of-order webhook: stale phone rejected, history preserved");

  // 4. Sync loop prevention: drain outbound city="Noida", SF echoes webhook as sync-bot@tequity.tech
  const outboxBefore = store.load().syncOutbox.length;
  await drainOutboxOnce(store, sfUrl, bucket);
  await new Promise((r) => setTimeout(r, 150)); // allow async echo webhook to land
  db = store.load();
  assert.equal(db.syncOutbox.length, outboxBefore, "Echoed webhook must not re-enqueue outbox");
  assert.equal(sf.calls.length, 1, "Only 1 outbound call sent to Salesforce");
  console.log("[PASS] 4. Sync loop prevention: echoed sync-bot webhook dropped");

  // 5. Outage + process restart + rate-limit enforcement
  sf.isDown = true;
  const burstCount = 10;
  for (let i = 1; i <= burstCount; i++) {
    store.portalEditContact({
      recordId: contact.id,
      editedBy: "finance.user@client.example",
      changedFields: { city: `City-${i}` },
    });
  }

  // Spawn worker while SF is down, let it hit 503, then kill it
  const w1 = spawn(process.execPath, [
    "--import",
    "tsx",
    "src/worker-process.ts",
    DB_PATH,
    sfUrl,
    String(DEMO_WORKER_RPS),
  ]);
  await new Promise((r) => setTimeout(r, 600));
  w1.kill("SIGKILL");
  await new Promise((r) => w1.once("exit", r));

  const pendingAfterCrash = store
    .load()
    .syncOutbox.filter((j) => j.status === "PENDING").length;
  assert.equal(pendingAfterCrash, burstCount, "All 10 jobs must survive worker crash");

  // Recover SF and start fresh worker process; measure drain duration under cap
  sf.isDown = false;
  const tStart = Date.now();
  const w2 = spawn(process.execPath, [
    "--import",
    "tsx",
    "src/worker-process.ts",
    DB_PATH,
    sfUrl,
    String(DEMO_WORKER_RPS),
  ]);

  while (true) {
    const remaining = store
      .load()
      .syncOutbox.filter((j) => j.status === "PENDING").length;
    if (remaining === 0) break;
    await new Promise((r) => setTimeout(r, 100));
  }
  const elapsedMs = Date.now() - tStart;
  w2.kill("SIGKILL");
  await new Promise((r) => w2.once("exit", r));

  // Wait briefly for any in-flight echo webhooks to settle
  await new Promise((r) => setTimeout(r, 150));
  assert.equal(sf.rateLimit429Count, 0, "Client rate limiter should prevent 429s");
  assert.ok(
    elapsedMs >= 1500,
    `10 calls at ${DEMO_WORKER_RPS} req/s must take >= 1500ms, took ${elapsedMs}ms`
  );
  console.log(
    `[PASS] 5. Outage + restart + rate limit: ${burstCount} jobs survived crash and drained in ${elapsedMs}ms with 0 HTTP 429s`
  );

  await webhook.close();
  await sf.stop();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
