import crypto from "node:crypto";
import { ENV } from "../config/env.ts";
import { JsonRow } from "./models.ts";

export function hashPasswordScrypt(password: string): string {
  const salt = crypto.randomBytes(16).toString("hex");
  const hash = crypto.scryptSync(password, salt, 64).toString("hex");
  return `scrypt$${salt}$${hash}`;
}

export function ensureSeededSuperAdmin(
  db: { users: JsonRow[]; setupClaimed: boolean },
  hashFn: (password: string) => string = hashPasswordScrypt
): { seeded: boolean; email: string } {
  const envEmail = ENV.SUPER_ADMIN_EMAIL;
  const envPassword = ENV.SUPER_ADMIN_PASSWORD;
  const envName = ENV.SUPER_ADMIN_NAME || "Super Admin";
  const envUsername = ENV.SUPER_ADMIN_USERNAME || "admin";

  // Always lock out public Super Admin registration/claiming
  db.setupClaimed = true;

  const existingSuper = db.users.find((u) => u.role === "super_admin");

  if (envEmail && envPassword) {
    if (existingSuper) {
      let changed = false;
      if (existingSuper.email.toLowerCase() !== envEmail) {
        existingSuper.email = envEmail;
        changed = true;
      }
      if (existingSuper.username !== envUsername) {
        existingSuper.username = envUsername;
        changed = true;
      }
      if (existingSuper.name !== envName) {
        existingSuper.name = envName;
        changed = true;
      }
      if (existingSuper.status !== "active") {
        existingSuper.status = "active";
        changed = true;
      }
      // Always sync hashed password when explicitly provided in env
      existingSuper.passwordHash = hashFn(envPassword);
      changed = true;
      return { seeded: changed, email: envEmail };
    }

    const adminUser: JsonRow = {
      id: "adm_super_01",
      username: envUsername,
      name: envName,
      email: envEmail,
      phone: "",
      photo: "",
      skills: [],
      experience: "",
      portfolio: "",
      social: {},
      position: "Super Admin",
      department: "Management Team",
      status: "active",
      role: "super_admin",
      joined: new Date().toISOString().slice(0, 10),
      showOnSite: false,
      passwordHash: hashFn(envPassword),
      loginHistory: [],
    };
    db.users.unshift(adminUser);
    return { seeded: true, email: envEmail };
  }

  // If SUPER_ADMIN_EMAIL/PASSWORD aren't set yet in env, keep any existing database Super Admin intact
  if (existingSuper) {
    return { seeded: false, email: String(existingSuper.email || "") };
  }

  return { seeded: false, email: "" };
}
