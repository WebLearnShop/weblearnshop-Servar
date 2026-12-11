import mongoose from "mongoose";
import { ENV } from "../config/env.ts";
import { AppConfigModel, COLLECTION_MODELS, JsonRow } from "./models.ts";

let mongoConnected = false;
let syncInFlight: Promise<void> | null = null;
let pendingState: Record<string, any> | null = null;
let flushTimer: ReturnType<typeof setTimeout> | null = null;

export function isMongoActive(): boolean {
  return mongoConnected && mongoose.connection.readyState === 1;
}

export async function connectMongo(): Promise<boolean> {
  if (!ENV.MONGODB_URI) {
    return false;
  }
  if (isMongoActive()) {
    return true;
  }
  try {
    await mongoose.connect(ENV.MONGODB_URI, {
      dbName: ENV.MONGODB_DB_NAME || undefined,
      serverSelectionTimeoutMS: 8000,
      maxPoolSize: 10,
    });
    mongoConnected = true;
    console.log(`[DB] Connected to MongoDB (${ENV.MONGODB_DB_NAME})`);
    return true;
  } catch (err) {
    mongoConnected = false;
    console.error("[DB] MongoDB connection failed — falling back to local storage:", (err as Error)?.message || err);
    return false;
  }
}

function resolveDocId(item: JsonRow, idx: number): string {
  if (typeof item?.id === "string" && item.id.trim()) return item.id.trim();
  if (typeof item?.token === "string" && item.token.trim()) return item.token.trim();
  if (typeof item?._id === "string" && item._id.trim()) return item._id.trim();
  return `row_${idx}`;
}

export async function hydrateStateFromMongo(baseState: Record<string, any>): Promise<Record<string, any> | null> {
  if (!isMongoActive()) return null;
  try {
    const configDocs = await AppConfigModel.find({}).lean();
    const hasExistingData =
      configDocs.length > 0 || (await COLLECTION_MODELS.users.countDocuments({})) > 0;

    if (!hasExistingData) {
      // First-time MongoDB bootstrap: seed collections cleanly from initial state
      await flushStateToMongoNow(baseState);
      return baseState;
    }

    const hydrated: Record<string, any> = { ...baseState };

    for (const cfg of configDocs) {
      if (cfg.key === "meta" && cfg.data && typeof cfg.data === "object") {
        hydrated.setupClaimed = true;
        if (cfg.data.courseActionPasscodeHash) {
          hydrated.courseActionPasscodeHash = String(cfg.data.courseActionPasscodeHash);
        }
      } else if (cfg.key === "settings" && cfg.data) {
        hydrated.settings = { ...baseState.settings, ...cfg.data };
      } else if (cfg.key === "content" && cfg.data) {
        hydrated.content = { ...baseState.content, ...cfg.data };
      } else if (cfg.key === "perms" && cfg.data) {
        hydrated.perms = { ...baseState.perms, ...cfg.data };
      } else if (cfg.key === "courseMentorOnly" && cfg.data) {
        hydrated.courseMentorOnly = { ...baseState.courseMentorOnly, ...cfg.data };
      }
    }

    await Promise.all(
      Object.entries(COLLECTION_MODELS).map(async ([field, Model]) => {
        const docs = await Model.find({}).sort({ updatedAt: -1 }).lean();
        hydrated[field] = docs.map((d: any) => d.data);
      })
    );

    return hydrated;
  } catch (err) {
    console.error("[DB] Failed to hydrate state from MongoDB:", (err as Error)?.message || err);
    return null;
  }
}

export async function flushStateToMongoNow(state: Record<string, any>): Promise<void> {
  if (!isMongoActive()) return;
  try {
    const singletonOps = [
      {
        key: "meta",
        data: {
          setupClaimed: true,
          courseActionPasscodeHash: state.courseActionPasscodeHash || "",
        },
      },
      { key: "settings", data: state.settings || {} },
      { key: "content", data: state.content || {} },
      { key: "perms", data: state.perms || {} },
      { key: "courseMentorOnly", data: state.courseMentorOnly || {} },
    ];

    await AppConfigModel.bulkWrite(
      singletonOps.map((s) => ({
        updateOne: {
          filter: { key: s.key },
          update: { $set: { key: s.key, data: s.data, updatedAt: new Date() } },
          upsert: true,
        },
      })),
      { ordered: false }
    );

    for (const [field, Model] of Object.entries(COLLECTION_MODELS)) {
      const arr: JsonRow[] = Array.isArray(state[field]) ? state[field] : [];
      const ids: string[] = [];
      const ops: any[] = [];
      const now = new Date();

      for (let i = 0; i < arr.length; i++) {
        const row = arr[i];
        if (!row || typeof row !== "object") continue;
        const docId = resolveDocId(row, i);
        ids.push(docId);
        ops.push({
          updateOne: {
            filter: { _docId: docId },
            update: { $set: { _docId: docId, data: row, updatedAt: now } },
            upsert: true,
          },
        });
      }

      if (ops.length > 0) {
        await Model.bulkWrite(ops, { ordered: false });
      }
      if (ids.length === 0) {
        await Model.deleteMany({});
      } else {
        await Model.deleteMany({ _docId: { $nin: ids } });
      }
    }
  } catch (err) {
    console.error("[DB] MongoDB sync error:", (err as Error)?.message || err);
  }
}

export function scheduleMongoSync(state: Record<string, any>): void {
  if (!isMongoActive()) return;
  pendingState = state;
  if (flushTimer) return;
  flushTimer = setTimeout(() => {
    flushTimer = null;
    const snap = pendingState;
    pendingState = null;
    if (!snap) return;
    const run = async () => {
      if (syncInFlight) {
        try {
          await syncInFlight;
        } catch {
          // ignore previous sync error
        }
      }
      await flushStateToMongoNow(snap);
    };
    syncInFlight = run().finally(() => {
      syncInFlight = null;
    });
  }, 120);
}
