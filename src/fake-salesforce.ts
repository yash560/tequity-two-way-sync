import http from "node:http";

export interface SfCallLog {
  method: string;
  path: string;
  body: Record<string, unknown>;
  actor: string;
  at: number;
}

export class FakeSalesforceServer {
  private server: http.Server | null = null;
  public isDown = false;
  public rateLimit429Count = 0;
  public calls: SfCallLog[] = [];
  private requestTimestamps: number[] = [];
  public webhookUrl: string | null = null;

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
      if (this.requestTimestamps.length >= this.maxRps) {
        this.rateLimit429Count += 1;
        res.writeHead(429, {
          "Content-Type": "application/json",
          "Retry-After": "1",
        });
        res.end(JSON.stringify({ error: "REQUEST_LIMIT_EXCEEDED" }));
        return;
      }
      this.requestTimestamps.push(now);

      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk as Buffer);
      const rawBody = Buffer.concat(chunks).toString("utf-8");
      const body = rawBody ? (JSON.parse(rawBody) as Record<string, unknown>) : {};
      const actor = (req.headers["x-sf-actor"] as string) || "unknown";

      this.calls.push({
        method: req.method ?? "GET",
        path: req.url ?? "/",
        body,
        actor,
        at: now,
      });

      const match = (req.url ?? "").match(/\/sobjects\/(Customer|Contact)\/([^/]+)$/);
      const sfId = match ? match[2] : `003SF_${Date.now()}`;

      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ id: sfId, success: true }));

      // Simulate Salesforce firing a webhook back for every write (including sync-bot)
      if (this.webhookUrl && (req.method === "PATCH" || req.method === "POST")) {
        const objectType = (req.url ?? "").includes("/Customer") ? "Customer" : "Contact";
        void fetch(this.webhookUrl, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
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
