import http from "node:http";
import { ObjectType } from "./store.js";

export interface SfCallLog {
  method: string;
  path: string;
  body: Record<string, unknown>;
  actor: string;
  at: number;
}

export interface SfMissedRecord {
  salesforceId: string;
  objectType: ObjectType;
  lastModifiedDate: string;
  lastModifiedBy: string;
  fields: Record<string, string | null>;
}

export class FakeSalesforceServer {
  private server: http.Server | null = null;
  public isDown = false;
  public rateLimit429Count = 0;
  public force429Remaining = 0;
  public calls: SfCallLog[] = [];
  private requestTimestamps: number[] = [];
  public webhookUrl: string | null = null;
  public webhookSecret = "test-webhook-secret";
  public portalUuidToSfId = new Map<string, string>();
  public missedRecords: SfMissedRecord[] = [];

  constructor(public readonly maxRps: number) {}

  async start(): Promise<string> {
    this.server = http.createServer(async (req, res) => {
      if (this.isDown) {
        res.writeHead(503, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "Service Unavailable (simulated 6h outage)" }));
        return;
      }

      const now = Date.now();
      this.requestTimestamps = this.requestTimestamps.filter((t) => now - t < 1000);
      if (this.force429Remaining > 0 || this.requestTimestamps.length >= this.maxRps) {
        if (this.force429Remaining > 0) this.force429Remaining -= 1;
        this.rateLimit429Count += 1;
        res.writeHead(429, {
          "Content-Type": "application/json",
          "Retry-After": "1",
        });
        res.end(JSON.stringify({ error: "REQUEST_LIMIT_EXCEEDED" }));
        return;
      }
      this.requestTimestamps.push(now);

      const urlObj = new URL(req.url ?? "/", "http://127.0.0.1");
      if (req.method === "GET" && urlObj.pathname === "/services/data/v61.0/query") {
        const since = Date.parse(urlObj.searchParams.get("since") ?? "1970-01-01T00:00:00Z");
        const matched = this.missedRecords.filter(
          (r) => Date.parse(r.lastModifiedDate) >= since
        );
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ records: matched }));
        return;
      }

      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk as Buffer);
      const rawBody = Buffer.concat(chunks).toString("utf-8");
      const body = rawBody ? (JSON.parse(rawBody) as Record<string, unknown>) : {};
      const actor = (req.headers["x-sf-actor"] as string) || "unknown";

      if (body.city === "INVALID_400") {
        res.writeHead(400, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "FIELD_CUSTOM_VALIDATION_EXCEPTION" }));
        return;
      }

      this.calls.push({
        method: req.method ?? "GET",
        path: urlObj.pathname,
        body,
        actor,
        at: now,
      });

      const extMatch = urlObj.pathname.match(
        /\/sobjects\/(Customer|Contact)\/portal_uuid__c\/([^/]+)$/
      );
      const idMatch = urlObj.pathname.match(/\/sobjects\/(Customer|Contact)\/([^/]+)$/);

      let sfId: string;
      if (extMatch) {
        const portalUuid = extMatch[2];
        if (!this.portalUuidToSfId.has(portalUuid)) {
          this.portalUuidToSfId.set(
            portalUuid,
            `003SF_${extMatch[1].slice(0, 3).toUpperCase()}_${this.portalUuidToSfId.size + 1}`
          );
        }
        sfId = this.portalUuidToSfId.get(portalUuid)!;
      } else if (idMatch) {
        sfId = idMatch[2];
      } else {
        sfId = `003SF_${Date.now()}`;
      }

      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ id: sfId, success: true }));

      if (this.webhookUrl && (req.method === "PATCH" || req.method === "POST")) {
        const objectType = urlObj.pathname.includes("/Customer") ? "Customer" : "Contact";
        void fetch(this.webhookUrl, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "x-webhook-secret": this.webhookSecret,
          },
          body: JSON.stringify({
            eventId: `evt_echo_${now}_${Math.random().toString(36).slice(2, 7)}`,
            recordId: sfId,
            objectType,
            occurredAt: new Date().toISOString(),
            changedBy: actor,
            changedFields: body,
          }),
        }).catch(() => {});
      }
    });

    await new Promise<void>((resolve) => this.server!.listen(0, "127.0.0.1", resolve));
    const addr = this.server.address() as { port: number };
    return `http://127.0.0.1:${addr.port}`;
  }

  async stop(): Promise<void> {
    if (!this.server) return;
    await new Promise<void>((resolve, reject) =>
      this.server!.close((err) => (err ? reject(err) : resolve()))
    );
    this.server = null;
  }
}
