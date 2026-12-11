import "dotenv/config";
import crypto from "node:crypto";

export const ENV = {
  NODE_ENV: process.env.NODE_ENV || "development",
  IS_VERCEL: process.env.VERCEL === "1",
  PORT: Number(process.env.PORT || 3000),
  APP_URL: (process.env.APP_URL || "").trim(),
  CORS_ORIGIN: (process.env.CORS_ORIGIN || "").trim(),
  MONGODB_URI: (process.env.MONGODB_URI || "").trim(),
  MONGODB_DB_NAME: (process.env.MONGODB_DB_NAME || "weblearnshop").trim(),
  SUPER_ADMIN_NAME: (process.env.SUPER_ADMIN_NAME || "Super Admin").trim(),
  SUPER_ADMIN_EMAIL: (process.env.SUPER_ADMIN_EMAIL || "").trim().toLowerCase(),
  SUPER_ADMIN_USERNAME: (process.env.SUPER_ADMIN_USERNAME || "admin").trim().toLowerCase(),
  SUPER_ADMIN_PASSWORD: (process.env.SUPER_ADMIN_PASSWORD || process.env.ADMIN_PASSCODE || "").trim(),
  COURSE_ACTION_PASSCODE: (process.env.COURSE_ACTION_PASSCODE || "").trim(),
  VIDEO_TICKET_SECRET: (process.env.VIDEO_TICKET_SECRET || "").trim() || crypto.randomBytes(32).toString("hex"),
  GEMINI_API_KEY: (process.env.GEMINI_API_KEY || "").trim(),
  BLOB_READ_WRITE_TOKEN: (process.env.BLOB_READ_WRITE_TOKEN || "").trim(),
};
