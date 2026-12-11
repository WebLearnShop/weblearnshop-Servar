import mongoose from "mongoose";
import { ENV } from "../config/env.ts";
import { AppConfigModel, COLLECTION_MODELS, JsonRow } from "./models.ts";

interface MongoGlobalCache {
  conn: typeof mongoose | null;
  promise: Promise<typeof mongoose> | null;
  syncedHashes: Record<string, string>;
}

const g = globalThis as typeof globalThis & { __wlsMongoCache?: MongoGlobalCache };
const mongoCache: MongoGlobalCache = (g.__wlsMongoCache ??= {
  conn: null,
  promise: null,
  syncedHashes: {},
});

export function isMongoActive(): boolean {
  return mongoose.connection.readyState === 1;
}

export async function connectMongo(): Promise<boolean> {
  if (!ENV.MONGODB_URI) {
    return false;
  }
  if (mongoose.connection.readyState === 1) {
    return true;
  }
  try {
    if (!mongoCache.promise) {
      mongoCache.promise = mongoose.connect(ENV.MONGODB_URI, {
        dbName: ENV.MONGODB_DB_NAME || undefined,
        serverSelectionTimeoutMS: 8000,
        maxPoolSize: 10,
      });
    }
    mongoCache.conn = await mongoCache.promise;
    if (Number(mongoose.connection.readyState) === 1) {
      return true;
    }
    mongoCache.promise = null;
    return false;
  } catch (err) {
    mongoCache.promise = null;
    mongoCache.conn = null;
    console.error("[DB] MongoDB connection failed:", (err as Error)?.message || err);
    return false;
  }
}

function resolveDocId(item: JsonRow, idx: number): string {
  if (typeof item?.id === "string" && item.id.trim()) return item.id.trim();
  if (typeof item?.token === "string" && item.token.trim()) return item.token.trim();
  if (typeof item?._id === "string" && item._id.trim()) return item._id.trim();
  return `row_${idx}`;
}

function snapshotHash(val: unknown): string {
  try {
    return JSON.stringify(val) ?? "";
  } catch {
    return "";
  }
}

export async function hydrateStateFromMongo(baseState: Record<string, any>): Promise<Record<string, any> | null> {
  const connected = isMongoActive() || (await connectMongo());
  if (!connected) return null;
  try {
    const configDocs = await AppConfigModel.find({}).lean();
    const hasExistingData =
      configDocs.length > 0 || (await COLLECTION_MODELS.users.countDocuments({})) > 0;

    if (!hasExistingData) {
      // First-time MongoDB bootstrap: seed collections cleanly from initial state
      await flushStateToMongoNow(baseState, true);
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
        mongoCache.syncedHashes[`col:${field}`] = snapshotHash(hydrated[field]);
      })
    );

    mongoCache.syncedHashes["cfg:meta"] = snapshotHash({
      setupClaimed: true,
      courseActionPasscodeHash: hydrated.courseActionPasscodeHash || "",
    });
    mongoCache.syncedHashes["cfg:settings"] = snapshotHash(hydrated.settings || {});
    mongoCache.syncedHashes["cfg:content"] = snapshotHash(hydrated.content || {});
    mongoCache.syncedHashes["cfg:perms"] = snapshotHash(hydrated.perms || {});
    mongoCache.syncedHashes["cfg:courseMentorOnly"] = snapshotHash(hydrated.courseMentorOnly || {});

    return hydrated;
  } catch (err) {
    console.error("[DB] Failed to hydrate state from MongoDB:", (err as Error)?.message || err);
    return null;
  }
}

export async function flushStateToMongoNow(state: Record<string, any>, forceAll = false): Promise<void> {
  const connected = isMongoActive() || (await connectMongo());
  if (!connected) return;
  try {
    const singletonCandidates = [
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

    const changedSingletons = singletonCandidates.filter((s) => {
      const h = snapshotHash(s.data);
      const cacheKey = `cfg:${s.key}`;
      if (!forceAll && mongoCache.syncedHashes[cacheKey] === h) return false;
      mongoCache.syncedHashes[cacheKey] = h;
      return true;
    });

    const tasks: Promise<unknown>[] = [];

    if (changedSingletons.length > 0) {
      const now = new Date();
      tasks.push(
        AppConfigModel.bulkWrite(
          changedSingletons.map((s) => ({
            updateOne: {
              filter: { key: s.key },
              update: { $set: { key: s.key, data: s.data, updatedAt: now } },
              upsert: true,
            },
          })),
          { ordered: false }
        )
      );
    }

    for (const [field, Model] of Object.entries(COLLECTION_MODELS)) {
      const arr: JsonRow[] = Array.isArray(state[field]) ? state[field] : [];
      const nextHash = snapshotHash(arr);
      const cacheKey = `col:${field}`;
      if (!forceAll && mongoCache.syncedHashes[cacheKey] === nextHash) {
        continue;
      }

      tasks.push(
        (async () => {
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
          mongoCache.syncedHashes[cacheKey] = nextHash;
        })()
      );
    }

    if (tasks.length > 0) {
      await Promise.all(tasks);
    }
  } catch (err) {
    console.error("[DB] MongoDB sync error:", (err as Error)?.message || err);
  }
}

export function clearMongoSyncCache(): void {
  mongoCache.syncedHashes = {};
}
