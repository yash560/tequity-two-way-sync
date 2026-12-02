import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";

export type ObjectType = "Customer" | "Contact";
export type SourceType = "salesforce" | "portal";

export interface CustomerRecord {
  id: string;
  salesforceId: string | null;
  name: string;
  status: string;
  ownerEmail: string;
  rowVersion: number;
  updatedAt: string;
}

export interface ContactRecord {
  id: string;
  salesforceId: string | null;
  customerId: string;
  fullName: string;
  phone: string | null;
  email: string | null;
  city: string | null;
  ownerEmail: string;
  rowVersion: number;
  updatedAt: string;
}

export interface FieldState {
  key: string; // `${objectType}:${recordId}:${fieldName}`
  lastOccurredAt: string;
  lastEventId: string;
  lastSource: SourceType;
}

export interface FieldHistoryEntry {
  id: number;
  objectType: ObjectType;
  recordId: string;
  fieldName: string;
  oldValue: string | null;
  newValue: string | null;
  changedBy: string;
  source: SourceType;
  occurredAt: string;
  applied: boolean;
  recordedAt: string;
}

export interface OutboxJob {
  id: number;
  objectType: ObjectType;
  recordId: string;
  operation: "CREATE" | "UPDATE";
  payload: Record<string, string | null>;
  status: "PENDING" | "DONE" | "DEAD";
  attempts: number;
  nextRetryAt: number; // epoch ms
  createdAt: string;
}

interface DbSnapshot {
  customers: Record<string, CustomerRecord>;
  contacts: Record<string, ContactRecord>;
  fieldState: Record<string, FieldState>;
  fieldHistory: FieldHistoryEntry[];
  inboundEvents: Record<string, string>;
  syncOutbox: OutboxJob[];
  nextHistoryId: number;
  nextOutboxId: number;
}

const EMPTY_DB = (): DbSnapshot => ({
  customers: {},
  contacts: {},
  fieldState: {},
  fieldHistory: [],
  inboundEvents: {},
  syncOutbox: [],
  nextHistoryId: 1,
  nextOutboxId: 1,
});

export class DurableStore {
  constructor(private readonly filePath: string) {
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    if (!fs.existsSync(filePath)) {
      this.save(EMPTY_DB());
    }
  }

  load(): DbSnapshot {
    for (let attempt = 0; attempt < 5; attempt++) {
      try {
        const raw = fs.readFileSync(this.filePath, "utf-8");
        return JSON.parse(raw) as DbSnapshot;
      } catch (err) {
        if (attempt === 4) throw err;
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 15);
      }
    }
    throw new Error("Unreachable");
  }

  save(db: DbSnapshot): void {
    const tmp = `${this.filePath}.${process.pid}.${Date.now()}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(db, null, 2), "utf-8");
    fs.renameSync(tmp, this.filePath);
  }

  private isNewer(
    incomingAt: string,
    incomingEventId: string,
    current?: FieldState
  ): boolean {
    if (!current) return true;
    const tNew = Date.parse(incomingAt);
    const tCur = Date.parse(current.lastOccurredAt);
    if (tNew > tCur) return true;
    if (tNew < tCur) return false;
    return incomingEventId > current.lastEventId;
  }

  applyInboundWebhook(input: {
    eventId: string;
    salesforceId: string;
    objectType: ObjectType;
    occurredAt: string;
    changedBy: string;
    changedFields: Record<string, string | null>;
  }): { status: "duplicate" | "loop_dropped" | "applied" } {
    if (input.changedBy === "sync-bot@tequity.tech") {
      return { status: "loop_dropped" };
    }

    const db = this.load();
    if (db.inboundEvents[input.eventId]) {
      return { status: "duplicate" };
    }
    db.inboundEvents[input.eventId] = new Date().toISOString();

    let recordId: string | undefined;
    if (input.objectType === "Customer") {
      const existing = Object.values(db.customers).find(
        (c) => c.salesforceId === input.salesforceId
      );
      if (existing) {
        recordId = existing.id;
      } else {
        recordId = crypto.randomUUID();
        db.customers[recordId] = {
          id: recordId,
          salesforceId: input.salesforceId,
          name: input.changedFields.name ?? "Unnamed Customer",
          status: input.changedFields.status ?? "Active",
          ownerEmail: input.changedFields.ownerEmail ?? input.changedBy,
          rowVersion: 1,
          updatedAt: input.occurredAt,
        };
      }
    } else {
      const existing = Object.values(db.contacts).find(
        (c) => c.salesforceId === input.salesforceId
      );
      if (existing) {
        recordId = existing.id;
      } else {
        recordId = crypto.randomUUID();
        const fallbackCust = Object.values(db.customers)[0]?.id ?? "unknown";
        db.contacts[recordId] = {
          id: recordId,
          salesforceId: input.salesforceId,
          customerId: input.changedFields.customerId ?? fallbackCust,
          fullName: input.changedFields.fullName ?? "Unnamed Contact",
          phone: input.changedFields.phone ?? null,
          email: input.changedFields.email ?? null,
          city: input.changedFields.city ?? null,
          ownerEmail: input.changedFields.ownerEmail ?? input.changedBy,
          rowVersion: 1,
          updatedAt: input.occurredAt,
        };
      }
    }

    const target =
      input.objectType === "Customer"
        ? (db.customers[recordId] as unknown as Record<string, unknown>)
        : (db.contacts[recordId] as unknown as Record<string, unknown>);

    for (const [field, newValue] of Object.entries(input.changedFields)) {
      const fsKey = `${input.objectType}:${recordId}:${field}`;
      const currentState = db.fieldState[fsKey];
      const oldValue = (target[field] as string | null | undefined) ?? null;
      const applied = this.isNewer(input.occurredAt, input.eventId, currentState);

      if (applied) {
        target[field] = newValue;
        target.updatedAt = input.occurredAt;
        db.fieldState[fsKey] = {
          key: fsKey,
          lastOccurredAt: input.occurredAt,
          lastEventId: input.eventId,
          lastSource: "salesforce",
        };
      }

      db.fieldHistory.push({
        id: db.nextHistoryId++,
        objectType: input.objectType,
        recordId,
        fieldName: field,
        oldValue,
        newValue,
        changedBy: input.changedBy,
        source: "salesforce",
        occurredAt: input.occurredAt,
        applied,
        recordedAt: new Date().toISOString(),
      });
    }

    this.save(db);
    return { status: "applied" };
  }

  portalEditContact(input: {
    recordId: string;
    editedBy: string;
    changedFields: Record<string, string | null>;
    occurredAt?: string;
  }): OutboxJob {
    const db = this.load();
    const contact = db.contacts[input.recordId];
    if (!contact) {
      throw new Error(`Contact ${input.recordId} not found`);
    }

    const occurredAt = input.occurredAt ?? new Date().toISOString();
    const eventId = `prt_${crypto.randomUUID()}`;
    const target = contact as unknown as Record<string, unknown>;

    for (const [field, newValue] of Object.entries(input.changedFields)) {
      const fsKey = `Contact:${contact.id}:${field}`;
      const oldValue = (target[field] as string | null | undefined) ?? null;
      target[field] = newValue;
      db.fieldState[fsKey] = {
        key: fsKey,
        lastOccurredAt: occurredAt,
        lastEventId: eventId,
        lastSource: "portal",
      };
      db.fieldHistory.push({
        id: db.nextHistoryId++,
        objectType: "Contact",
        recordId: contact.id,
        fieldName: field,
        oldValue,
        newValue,
        changedBy: input.editedBy,
        source: "portal",
        occurredAt,
        applied: true,
        recordedAt: new Date().toISOString(),
      });
    }

    contact.rowVersion += 1;
    contact.updatedAt = occurredAt;

    const job: OutboxJob = {
      id: db.nextOutboxId++,
      objectType: "Contact",
      recordId: contact.id,
      operation: contact.salesforceId ? "UPDATE" : "CREATE",
      payload: input.changedFields,
      status: "PENDING",
      attempts: 0,
      nextRetryAt: Date.now(),
      createdAt: occurredAt,
    };
    db.syncOutbox.push(job);
    this.save(db);
    return job;
  }

  getReadyOutboxJobs(limit = 20): OutboxJob[] {
    const db = this.load();
    const now = Date.now();
    return db.syncOutbox
      .filter((j) => j.status === "PENDING" && j.nextRetryAt <= now)
      .slice(0, limit);
  }

  markOutboxDone(jobId: number, salesforceId?: string): void {
    const db = this.load();
    const job = db.syncOutbox.find((j) => j.id === jobId);
    if (!job) return;
    job.status = "DONE";
    if (salesforceId) {
      if (job.objectType === "Customer" && db.customers[job.recordId]) {
        db.customers[job.recordId].salesforceId = salesforceId;
      } else if (job.objectType === "Contact" && db.contacts[job.recordId]) {
        db.contacts[job.recordId].salesforceId = salesforceId;
      }
    }
    this.save(db);
  }

  markOutboxRetry(jobId: number, delayMs: number): void {
    const db = this.load();
    const job = db.syncOutbox.find((j) => j.id === jobId);
    if (!job) return;
    job.attempts += 1;
    job.nextRetryAt = Date.now() + delayMs;
    this.save(db);
  }
}
