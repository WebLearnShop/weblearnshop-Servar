import "dotenv/config";
import fs from "node:fs";
import path from "node:path";
import mongoose from "mongoose";
import { ENV } from "./config/env.ts";
import { connectMongo, flushStateToMongoNow } from "./db/mongo.ts";
import { ensureSeededSuperAdmin, hashPasswordScrypt } from "./db/seedAdmin.ts";
import { normalizeDb } from "./serverApp.ts";

async function migrate() {
  if (!ENV.MONGODB_URI) {
    console.error("[Migrate] MONGODB_URI is required in .env before running migration.");
    process.exit(1);
  }

  const dbFile = path.resolve(process.cwd(), ".data", "db.json");
  if (!fs.existsSync(dbFile)) {
    console.error(`[Migrate] No local snapshot found at ${dbFile}`);
    process.exit(1);
  }

  const raw = JSON.parse(fs.readFileSync(dbFile, "utf8"));
  const state = normalizeDb(raw);
  ensureSeededSuperAdmin(state, hashPasswordScrypt);

  const ok = await connectMongo();
  if (!ok) {
    console.error("[Migrate] Could not connect to MongoDB.");
    process.exit(1);
  }

  await flushStateToMongoNow(state as unknown as Record<string, any>, true);
  await mongoose.disconnect();
  console.log("[Migrate] Successfully migrated .data/db.json into MongoDB.");
}

migrate().catch((err) => {
  console.error("[Migrate] Failed:", err);
  process.exit(1);
});
