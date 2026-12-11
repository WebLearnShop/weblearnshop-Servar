import "dotenv/config";
import mongoose from "mongoose";
import { ENV } from "./config/env.ts";
import { connectMongo, flushStateToMongoNow, hydrateStateFromMongo, isMongoActive } from "./db/mongo.ts";
import { ensureSeededSuperAdmin, hashPasswordScrypt } from "./db/seedAdmin.ts";
import { flushPendingMongoWrites, getDbSnapshot, persistDbSnapshot } from "./serverApp.ts";

async function runSeed() {
  if (!ENV.SUPER_ADMIN_EMAIL || !ENV.SUPER_ADMIN_PASSWORD) {
    console.error(
      "[Seed] Please set SUPER_ADMIN_EMAIL and SUPER_ADMIN_PASSWORD in your environment before running seed:admin."
    );
    process.exit(1);
  }
  if (ENV.SUPER_ADMIN_PASSWORD.length < 8) {
    console.error("[Seed] SUPER_ADMIN_PASSWORD must be at least 8 characters.");
    process.exit(1);
  }

  const connected = await connectMongo();
  let state = getDbSnapshot();
  if (connected) {
    const mongoState = await hydrateStateFromMongo(state);
    if (mongoState) {
      state = mongoState as typeof state;
    }
  }

  const result = ensureSeededSuperAdmin(state, hashPasswordScrypt);
  persistDbSnapshot(state);
  if (isMongoActive()) {
    await flushPendingMongoWrites();
    await flushStateToMongoNow(state, true);
    await mongoose.disconnect();
  }

  console.log(
    `[Seed] Super Admin ready (${result.email}) in ${connected ? "MongoDB" : "local fallback storage"}.`
  );
}

runSeed().catch((err) => {
  console.error("[Seed] Failed:", err);
  process.exit(1);
});
