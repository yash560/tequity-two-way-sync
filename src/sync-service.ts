import http from "node:http";
import { DurableStore, ObjectType } from "./store.js";

export class TokenBucket {
  private nextAvailableAt = 0;
  private readonly intervalMs: number;

  constructor(private readonly rps: number) {
    this.intervalMs = Math.ceil(1000 / rps);
  }

  pauseFor(ms: number): void {
    const resumeAt = Date.now() + ms;
    if (resumeAt > this.nextAvailableAt) {
      this.nextAvailableAt = resumeAt;
    }
  }

  async acquire(): Promise<void> {
    const now = Date.now();
    const waitMs = Math.max(0, this.nextAvailableAt - now);
    this.nextAvailableAt = Math.max(now, this.nextAvailableAt) + this.intervalMs;
    if (waitMs > 0) {
      await new Promise((r) => setTimeout(r, waitMs));
    }
  }
}

export async function startWebhookServer(
  store: DurableStore,
  webhookSecret = "test-webhook-secret"
): Promise<{ url: string; close: () => Promise<void> }> {
  const server = http.createServer(async (req, res) => {
    if (req.method !== "POST" || req.url !== "/webhooks/salesforce") {
      res.writeHead(404);
      res.end("Not Found");
      return;
    }

    if (req.headers["x-webhook-secret"] !== webhookSecret) {
      res.writeHead(401, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "Unauthorized webhook signature" }));
      return;
    }

    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf-8")) as {
      eventId: string;
      recordId: string;
      objectType: ObjectType;
      occurredAt: string;
      changedBy: string;
      changedFields: Record<string, string | null>;
      customerSalesforceId?: string;
    };

    const result = store.applyInboundWebhook({
      eventId: body.eventId,
      salesforceId: body.recordId,
      objectType: body.objectType,
      occurredAt: body.occurredAt,
      changedBy: body.changedBy,
      changedFields: body.changedFields,
      customerSalesforceId: body.customerSalesforceId,
    });

    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(result));
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address() as { port: number };
  return {
    url: `http://127.0.0.1:${addr.port}/webhooks/salesforce`,
    close: () =>
      new Promise<void>((resolve, reject) =>
        server.close((err) => (err ? reject(err) : resolve()))
      ),
  };
}

export async function drainOutboxOnce(
  store: DurableStore,
  sfBaseUrl: string,
  bucket: TokenBucket
): Promise<{ processed: number; failed: number }> {
  const jobs = store.claimReadyOutboxJobs(20);
  let processed = 0;
  let failed = 0;

  for (const job of jobs) {
    const db = store.load();
    const record =
      job.objectType === "Customer"
        ? db.customers[job.recordId]
        : db.contacts[job.recordId];

    if (!record) {
      store.markOutboxDone(job.id);
      continue;
    }

    const isCreate = job.operation === "CREATE" || !record.salesforceId;
    const outboundBody: Record<string, string | null> = { ...job.payload };

    if (job.objectType === "Contact" && isCreate) {
      const contact = db.contacts[job.recordId];
      const parent = db.customers[contact.customerId];
      if (!parent || !parent.salesforceId) {
        store.markOutboxRetry(job.id, 200);
        continue;
      }
      outboundBody.customerSalesforceId = parent.salesforceId;
    }

    await bucket.acquire();

    const url = isCreate
      ? `${sfBaseUrl}/services/data/v61.0/sobjects/${job.objectType}/portal_uuid__c/${job.recordId}`
      : `${sfBaseUrl}/services/data/v61.0/sobjects/${job.objectType}/${record.salesforceId}`;

    try {
      const resp = await fetch(url, {
        method: "PATCH",
        headers: {
          "Content-Type": "application/json",
          "x-sf-actor": "sync-bot@tequity.tech",
        },
        body: JSON.stringify(outboundBody),
      });

      if (resp.ok) {
        const data = (await resp.json()) as { id?: string };
        store.markOutboxDone(job.id, isCreate ? data.id : undefined);
        processed += 1;
      } else if (resp.status === 429) {
        const retryAfterMs = Number(resp.headers.get("retry-after") ?? "1") * 1000;
        bucket.pauseFor(retryAfterMs);
        store.markOutboxRetry(job.id, retryAfterMs);
        failed += 1;
      } else if (resp.status >= 400 && resp.status < 500) {
        const errText = await resp.text();
        store.markOutboxDead(job.id, `HTTP ${resp.status}: ${errText}`);
        failed += 1;
      } else {
        const jitter = Math.floor(Math.random() * 100);
        const backoff = Math.min(60_000, 1000 * 2 ** job.attempts) + jitter;
        store.markOutboxRetry(job.id, backoff);
        failed += 1;
      }
    } catch {
      const jitter = Math.floor(Math.random() * 100);
      const backoff = Math.min(60_000, 1000 * 2 ** job.attempts) + jitter;
      store.markOutboxRetry(job.id, backoff);
      failed += 1;
    }
  }

  return { processed, failed };
}

export async function runReconciliationSweep(
  store: DurableStore,
  sfBaseUrl: string,
  bucket: TokenBucket,
  sinceIso: string
): Promise<number> {
  await bucket.acquire();
  const resp = await fetch(
    `${sfBaseUrl}/services/data/v61.0/query?since=${encodeURIComponent(sinceIso)}`,
    { method: "GET" }
  );
  if (!resp.ok) {
    throw new Error(`Reconciliation query failed: HTTP ${resp.status}`);
  }
  const data = (await resp.json()) as {
    records: Array<{
      salesforceId: string;
      objectType: ObjectType;
      lastModifiedDate: string;
      lastModifiedBy: string;
      fields: Record<string, string | null>;
    }>;
  };
  return store.reconcileFromSalesforce(data.records);
}
