import http from "node:http";
import { DurableStore, ObjectType } from "./store.js";

export class TokenBucket {
  private nextAvailableAt = 0;
  private readonly intervalMs: number;

  constructor(private readonly rps: number) {
    this.intervalMs = Math.ceil(1000 / rps);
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
  store: DurableStore
): Promise<{ url: string; close: () => Promise<void> }> {
  const server = http.createServer(async (req, res) => {
    if (req.method !== "POST" || req.url !== "/webhooks/salesforce") {
      res.writeHead(404);
      res.end("Not Found");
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
    };

    const result = store.applyInboundWebhook({
      eventId: body.eventId,
      salesforceId: body.recordId,
      objectType: body.objectType,
      occurredAt: body.occurredAt,
      changedBy: body.changedBy,
      changedFields: body.changedFields,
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
  const jobs = store.getReadyOutboxJobs(20);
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

    // Dependency gate: Contact CREATE waits until parent Customer has salesforceId
    if (job.objectType === "Contact" && job.operation === "CREATE") {
      const contact = db.contacts[job.recordId];
      const parent = db.customers[contact.customerId];
      if (parent && !parent.salesforceId) {
        store.markOutboxRetry(job.id, 200);
        continue;
      }
    }

    await bucket.acquire();

    const isCreate = job.operation === "CREATE" || !record.salesforceId;
    const url = isCreate
      ? `${sfBaseUrl}/services/data/v61.0/sobjects/${job.objectType}`
      : `${sfBaseUrl}/services/data/v61.0/sobjects/${job.objectType}/${record.salesforceId}`;

    try {
      const resp = await fetch(url, {
        method: isCreate ? "POST" : "PATCH",
        headers: {
          "Content-Type": "application/json",
          "x-sf-actor": "sync-bot@tequity.tech",
        },
        body: JSON.stringify(job.payload),
      });

      if (resp.ok) {
        const data = (await resp.json()) as { id?: string };
        store.markOutboxDone(job.id, isCreate ? data.id : undefined);
        processed += 1;
      } else if (resp.status === 429) {
        const retryAfter = Number(resp.headers.get("retry-after") ?? "1") * 1000;
        store.markOutboxRetry(job.id, retryAfter);
        failed += 1;
      } else {
        const backoff = Math.min(5000, 100 * 2 ** job.attempts);
        store.markOutboxRetry(job.id, backoff);
        failed += 1;
      }
    } catch {
      const backoff = Math.min(5000, 100 * 2 ** job.attempts);
      store.markOutboxRetry(job.id, backoff);
      failed += 1;
    }
  }

  return { processed, failed };
}
