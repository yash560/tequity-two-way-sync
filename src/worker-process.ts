import { DurableStore } from "./store.js";
import { drainOutboxOnce, TokenBucket } from "./sync-service.js";

const [, , dbPath, sfBaseUrl, rpsArg] = process.argv;
if (!dbPath || !sfBaseUrl) {
  console.error("Usage: tsx src/worker-process.ts <dbPath> <sfBaseUrl> [maxRps]");
  process.exit(2);
}

const store = new DurableStore(dbPath);
const bucket = new TokenBucket(Number(rpsArg ?? "5"));

async function loop(): Promise<void> {
  while (true) {
    await drainOutboxOnce(store, sfBaseUrl, bucket);
    await new Promise((r) => setTimeout(r, 50));
  }
}

void loop();
