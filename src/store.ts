import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";

export type ObjectType = "Customer" | "Contact";
export type SourceType = "salesforce" | "portal";

export class ConflictError extends Error {
  public readonly statusCode = 409;
  constructor(message: string) {
    super(message);
    this.name = "ConflictError";
  }
}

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
  status: "PENDING" | "IN_FLIGHT" | "DONE" | "DEAD";
  errorReason?: string;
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

  private resolveInboundCustomer(
    db: DbSnapshot,
    salesforceId: string,
    changedBy: string,
    occurredAt: string
  ): string {
    const existing = Object.values(db.customers).find(
      (c) => c.salesforceId === salesforceId
    );
    if (existing) return existing.id;
    const id = crypto.randomUUID();
    db.customers[id] = {
      id,
      salesforceId,
      name: "Stub Customer",
      status: "Active",
      ownerEmail: changedBy,
      rowVersion: 1,
      updatedAt: occurredAt,
    };
    return id;
  }

  applyInboundWebhook(input: {
    eventId: string;
    salesforceId: string;
    objectType: ObjectType;
    occurredAt: string;
    changedBy: string;
    changedFields: Record<string, string | null>;
    customerSalesforceId?: string;
  }): { status: "duplicate" | "loop_dropped" | "applied" } {
    if (input.changedBy === "sync-bot@tequity.tech") {
      return { status: "loop_dropped" };
    }

    const db = this.load();
    if (db.inboundEvents[input.eventId]) {
      return { status: "duplicate" };
    }
    db.inboundEvents[input.eventId] = new Date().toISOString();

    let recordId: string;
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
        const parentId = input.customerSalesforceId
          ? this.resolveInboundCustomer(
              db,
              input.customerSalesforceId,
              input.changedBy,
              input.occurredAt
            )
          : Object.values(db.customers)[0]?.id ?? "unknown";
        db.contacts[recordId] = {
          id: recordId,
          salesforceId: input.salesforceId,
          customerId: parentId,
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

  portalCreateCustomer(input: {
    name: string;
    status: string;
    ownerEmail: string;
    occurredAt?: string;
  }): { customer: CustomerRecord; job: OutboxJob } {
    const db = this.load();
    const id = crypto.randomUUID();
    const occurredAt = input.occurredAt ?? new Date().toISOString();
    const eventId = `prt_${crypto.randomUUID()}`;

    const customer: CustomerRecord = {
      id,
      salesforceId: null,
      name: input.name,
      status: input.status,
      ownerEmail: input.ownerEmail,
      rowVersion: 1,
      updatedAt: occurredAt,
    };
    db.customers[id] = customer;

    const fields: Record<string, string | null> = {
      name: input.name,
      status: input.status,
      ownerEmail: input.ownerEmail,
    };
    for (const [field, val] of Object.entries(fields)) {
      const fsKey = `Customer:${id}:${field}`;
      db.fieldState[fsKey] = {
        key: fsKey,
        lastOccurredAt: occurredAt,
        lastEventId: eventId,
        lastSource: "portal",
      };
      db.fieldHistory.push({
        id: db.nextHistoryId++,
        objectType: "Customer",
        recordId: id,
        fieldName: field,
        oldValue: null,
        newValue: val,
        changedBy: input.ownerEmail,
        source: "portal",
        occurredAt,
        applied: true,
        recordedAt: new Date().toISOString(),
      });
    }

    const job: OutboxJob = {
      id: db.nextOutboxId++,
      objectType: "Customer",
      recordId: id,
      operation: "CREATE",
      payload: fields,
      status: "PENDING",
      attempts: 0,
      nextRetryAt: Date.now(),
      createdAt: occurredAt,
    };
    db.syncOutbox.push(job);
    this.save(db);
    return { customer, job };
  }

  portalCreateContact(input: {
    customerId: string;
    fullName: string;
    phone?: string | null;
    email?: string | null;
    city?: string | null;
    ownerEmail: string;
    occurredAt?: string;
  }): { contact: ContactRecord; job: OutboxJob } {
    const db = this.load();
    if (!db.customers[input.customerId]) {
      throw new Error(`Parent customer ${input.customerId} not found`);
    }
    const id = crypto.randomUUID();
    const occurredAt = input.occurredAt ?? new Date().toISOString();
    const eventId = `prt_${crypto.randomUUID()}`;

    const contact: ContactRecord = {
      id,
      salesforceId: null,
      customerId: input.customerId,
      fullName: input.fullName,
      phone: input.phone ?? null,
      email: input.email ?? null,
      city: input.city ?? null,
      ownerEmail: input.ownerEmail,
      rowVersion: 1,
      updatedAt: occurredAt,
    };
    db.contacts[id] = contact;

    const fields: Record<string, string | null> = {
      fullName: input.fullName,
      phone: contact.phone,
      email: contact.email,
      city: contact.city,
      ownerEmail: input.ownerEmail,
    };
    for (const [field, val] of Object.entries(fields)) {
      const fsKey = `Contact:${id}:${field}`;
      db.fieldState[fsKey] = {
        key: fsKey,
        lastOccurredAt: occurredAt,
        lastEventId: eventId,
        lastSource: "portal",
      };
      db.fieldHistory.push({
        id: db.nextHistoryId++,
        objectType: "Contact",
        recordId: id,
        fieldName: field,
        oldValue: null,
        newValue: val,
        changedBy: input.ownerEmail,
        source: "portal",
        occurredAt,
        applied: true,
        recordedAt: new Date().toISOString(),
      });
    }

    const job: OutboxJob = {
      id: db.nextOutboxId++,
      objectType: "Contact",
      recordId: id,
      operation: "CREATE",
      payload: fields,
      status: "PENDING",
      attempts: 0,
      nextRetryAt: Date.now(),
      createdAt: occurredAt,
    };
    db.syncOutbox.push(job);
    this.save(db);
    return { contact, job };
  }

  portalEditContact(input: {
    recordId: string;
    editedBy: string;
    changedFields: Record<string, string | null>;
    expectedRowVersion?: number;
    occurredAt?: string;
  }): OutboxJob {
    const db = this.load();
    const contact = db.contacts[input.recordId];
    if (!contact) {
      throw new Error(`Contact ${input.recordId} not found`);
    }
    if (
      input.expectedRowVersion !== undefined &&
      contact.rowVersion !== input.expectedRowVersion
    ) {
      throw new ConflictError(
        `Version mismatch: expected ${input.expectedRowVersion}, actual ${contact.rowVersion}`
      );
    }

    const occurredAt = input.occurredAt ?? new Date().toISOString();
    const eventId = `prt_${crypto.randomUUID()}`;
    const target = contact as unknown as Record<string, unknown>;

    for (const [field, newValue] of Object.entries(input.changedFields)) {
      const fsKey = `Contact:${contact.id}:${field}`;
      const currentState = db.fieldState[fsKey];
      const oldValue = (target[field] as string | null | undefined) ?? null;
      const applied = this.isNewer(occurredAt, eventId, currentState);

      if (applied) {
        target[field] = newValue;
        db.fieldState[fsKey] = {
          key: fsKey,
          lastOccurredAt: occurredAt,
          lastEventId: eventId,
          lastSource: "portal",
        };
      }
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
        applied,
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

  claimReadyOutboxJobs(limit = 20): OutboxJob[] {
    const db = this.load();
    const now = Date.now();
    const inFlightKeys = new Set(
      db.syncOutbox
        .filter((j) => j.status === "IN_FLIGHT")
        .map((j) => `${j.objectType}:${j.recordId}`)
    );

    const claimed: OutboxJob[] = [];
    for (const job of db.syncOutbox) {
      if (claimed.length >= limit) break;
      const key = `${job.objectType}:${job.recordId}`;
      if (job.status === "PENDING" && job.nextRetryAt <= now && !inFlightKeys.has(key)) {
        job.status = "IN_FLIGHT";
        inFlightKeys.add(key);
        claimed.push({ ...job });
      }
    }
    if (claimed.length > 0) {
      this.save(db);
    }
    return claimed;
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
    job.status = "PENDING";
    job.attempts += 1;
    job.nextRetryAt = Date.now() + delayMs;
    this.save(db);
  }

  markOutboxDead(jobId: number, reason: string): void {
    const db = this.load();
    const job = db.syncOutbox.find((j) => j.id === jobId);
    if (!job) return;
    job.status = "DEAD";
    job.errorReason = reason;
    this.save(db);
  }

  reconcileFromSalesforce(
    records: Array<{
      salesforceId: string;
      objectType: ObjectType;
      lastModifiedDate: string;
      lastModifiedBy: string;
      fields: Record<string, string | null>;
    }>
  ): number {
    let appliedCount = 0;
    for (const rec of records) {
      if (rec.lastModifiedBy === "sync-bot@tequity.tech") continue;
      const res = this.applyInboundWebhook({
        eventId: `reconcile_${rec.salesforceId}_${rec.lastModifiedDate}`,
        salesforceId: rec.salesforceId,
        objectType: rec.objectType,
        occurredAt: rec.lastModifiedDate,
        changedBy: rec.lastModifiedBy,
        changedFields: rec.fields,
      });
      if (res.status === "applied") appliedCount += 1;
    }
    return appliedCount;
  }
}
