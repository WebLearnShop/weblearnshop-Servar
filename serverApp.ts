import { GoogleGenAI } from "@google/genai";
import { generateClientTokenFromReadWriteToken, handleUpload, type HandleUploadBody } from "@vercel/blob/client";
import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import express, { CookieOptions, NextFunction, Request, Response } from "express";
import { ENV } from "./config/env.ts";
import { JsonRow } from "./db/models.ts";
import { connectMongo, flushStateToMongoNow, hydrateStateFromMongo, isMongoActive } from "./db/mongo.ts";
import { ensureSeededSuperAdmin, hashPasswordScrypt } from "./db/seedAdmin.ts";
import {
  apiRateLimiter,
  authRateLimiter,
  buildCorsMiddleware,
  buildHelmetMiddleware,
  globalErrorHandler,
  publicFormRateLimiter,
  sanitizeNoSqlInput,
} from "./middleware/security.ts";
import {
  contactSchema,
  gradeSubmissionSchema,
  loginSchema,
  orderCreateSchema,
  orderMessageSchema,
  registerSchema,
  validateBody,
} from "./validators/schemas.ts";

export interface DbState {
  setupClaimed: boolean;
  courseActionPasscodeHash?: string;
  settings: JsonRow;
  content: JsonRow;
  perms: Record<string, Record<string, string>>;
  courseMentorOnly: Record<string, boolean>;
  users: JsonRow[];
  applications: JsonRow[];
  contacts: JsonRow[];
  notices: JsonRow[];
  projects: JsonRow[];
  files: JsonRow[];
  comments: JsonRow[];
  timelogs: JsonRow[];
  tasks: JsonRow[];
  invoices: JsonRow[];
  payments: JsonRow[];
  expenses: JsonRow[];
  tickets: JsonRow[];
  messages: JsonRow[];
  notifications: JsonRow[];
  logs: JsonRow[];
  sessions: JsonRow[];
  invites: JsonRow[];
  courses: JsonRow[];
  courseFolders: JsonRow[];
  studentProgress: JsonRow[];
  coursePurchases: JsonRow[];
  batchSupport: JsonRow[];
  orders: JsonRow[];
}

const DATA_DIR = path.resolve(process.cwd(), ".data");
const DB_FILE = path.join(DATA_DIR, "db.json");
const VIDEO_UPLOAD_DIR = path.join(DATA_DIR, "videos");
const SESSION_COOKIE = "wls_session";
const MODULES = [
  "members",
  "recruitment",
  "clients",
  "projects",
  "tasks",
  "finance",
  "tickets",
  "reports",
  "roles",
  "settings",
  "courses",
];

function createBaseState(): DbState {
  return {
    setupClaimed: true,
    courseActionPasscodeHash: "",
    settings: {
      siteName: "Web Learn Shop",
      tagline: "Modern Web Engineering Studio & Learning Academy",
      email: "hello@weblearnshop.com",
      phone: "+880 1700-000000",
      address: "Dhaka, Bangladesh",
      hours: "Sat–Thu · 10:00 AM – 7:00 PM",
      facebook: "",
      linkedin: "",
      github: "",
      whatsapp: "",
    },
    content: {},
    perms: {
      admin: {
        members: "cruda",
        recruitment: "cruda",
        clients: "cruda",
        projects: "cruda",
        tasks: "cruda",
        finance: "cruda",
        tickets: "cruda",
        reports: "r",
        roles: "r",
        settings: "ru",
        courses: "cruda",
      },
      hr: {
        members: "cru",
        recruitment: "cruda",
        clients: "r",
        projects: "r",
        tasks: "ru",
        finance: "",
        tickets: "r",
        reports: "r",
        roles: "",
        settings: "",
        courses: "r",
      },
      pm: {
        members: "r",
        recruitment: "r",
        clients: "cru",
        projects: "cruda",
        tasks: "cruda",
        finance: "r",
        tickets: "ru",
        reports: "r",
        roles: "",
        settings: "",
        courses: "ru",
      },
      leader: {
        members: "r",
        recruitment: "r",
        clients: "r",
        projects: "ru",
        tasks: "cru",
        finance: "",
        tickets: "ru",
        reports: "r",
        roles: "",
        settings: "",
        courses: "ru",
      },
      member: {
        members: "r",
        recruitment: "",
        clients: "r",
        projects: "r",
        tasks: "ru",
        finance: "",
        tickets: "ru",
        reports: "",
        roles: "",
        settings: "",
        courses: "r",
      },
      accountant: {
        members: "r",
        recruitment: "",
        clients: "r",
        projects: "r",
        tasks: "r",
        finance: "cruda",
        tickets: "r",
        reports: "r",
        roles: "",
        settings: "",
        courses: "",
      },
      support: {
        members: "r",
        recruitment: "",
        clients: "r",
        projects: "r",
        tasks: "r",
        finance: "",
        tickets: "cruda",
        reports: "",
        roles: "",
        settings: "r",
        courses: "r",
      },
    },
    courseMentorOnly: {
      admin: false,
      hr: true,
      pm: true,
      leader: true,
      member: true,
      accountant: true,
      support: true,
    },
    users: [],
    applications: [],
    contacts: [],
    notices: [],
    projects: [],
    files: [],
    comments: [],
    timelogs: [],
    tasks: [],
    invoices: [],
    payments: [],
    expenses: [],
    tickets: [],
    messages: [],
    notifications: [],
    logs: [],
    sessions: [],
    invites: [],
    courses: [],
    courseFolders: [],
    studentProgress: [],
    coursePurchases: [],
    batchSupport: [],
    orders: [],
  };
}

export function normalizeDb(raw: any): DbState {
  const base = createBaseState();
  const out: any = { ...base, ...(raw && typeof raw === "object" ? raw : {}) };
  out.setupClaimed = true;
  out.settings = { ...base.settings, ...(out.settings || {}) };
  out.content = out.content && typeof out.content === "object" ? out.content : {};
  out.perms = { ...base.perms, ...(out.perms || {}) };
  out.courseMentorOnly = { ...base.courseMentorOnly, ...(out.courseMentorOnly || {}) };
  for (const key of [
    "users",
    "applications",
    "contacts",
    "notices",
    "projects",
    "files",
    "comments",
    "timelogs",
    "tasks",
    "invoices",
    "payments",
    "expenses",
    "tickets",
    "messages",
    "notifications",
    "logs",
    "sessions",
    "invites",
    "courses",
    "courseFolders",
    "studentProgress",
    "coursePurchases",
    "batchSupport",
    "orders",
  ] as const) {
    if (!Array.isArray(out[key])) out[key] = [];
  }
  return out as DbState;
}

function isReadOnlyRuntime(): boolean {
  return ENV.IS_VERCEL || ENV.NODE_ENV === "production";
}

function loadLocalDb(): DbState {
  if (isReadOnlyRuntime() || ENV.MONGODB_URI) {
    return createBaseState();
  }
  try {
    if (fs.existsSync(DB_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(DB_FILE, "utf8"));
      return normalizeDb(parsed);
    }
  } catch (err) {
    console.error("[DB] Failed reading local fallback file:", (err as Error)?.message || err);
  }
  return createBaseState();
}

let db: DbState = loadLocalDb();
let dbDirty = false;
let initializedOnce = false;
let lastHydratedAt = 0;
let initInFlight: Promise<void> | null = null;

export function getDbSnapshot(): DbState {
  return db;
}

export function persistDbSnapshot(nextDb?: DbState): void {
  if (nextDb) {
    db = normalizeDb(nextDb);
  }
  dbDirty = true;
  if (!isReadOnlyRuntime() && !ENV.MONGODB_URI && !isMongoActive()) {
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      const tmp = `${DB_FILE}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify(db, null, 2), "utf8");
      fs.renameSync(tmp, DB_FILE);
    } catch (err) {
      console.error("[DB] Local fallback write warning:", (err as Error)?.message || err);
    }
  }
}

let flushInFlight: Promise<void> | null = null;

export async function flushPendingMongoWrites(): Promise<void> {
  if (!dbDirty) return;
  if (!(isMongoActive() || (ENV.MONGODB_URI && (await connectMongo())))) return;
  if (flushInFlight) {
    await flushInFlight;
    if (!dbDirty) return;
  }
  flushInFlight = (async () => {
    while (dbDirty) {
      dbDirty = false;
      await flushStateToMongoNow(db as unknown as Record<string, any>);
    }
  })().finally(() => {
    flushInFlight = null;
  });
  await flushInFlight;
}

function saveDb() {
  persistDbSnapshot();
}

export async function ensureServerlessReady(forceRefresh = false): Promise<void> {
  const needsColdInit = !initializedOnce;
  const needsVercelRefresh =
    ENV.IS_VERCEL && Boolean(ENV.MONGODB_URI) && !dbDirty && (forceRefresh || Date.now() - lastHydratedAt > 1500);

  if (!needsColdInit && !needsVercelRefresh) {
    return;
  }

  if (initInFlight) {
    await initInFlight;
    return;
  }

  initInFlight = (async () => {
    const connected = await connectMongo();
    if (connected) {
      const mongoState = await hydrateStateFromMongo(db as unknown as Record<string, any>);
      if (mongoState) {
        db = normalizeDb(mongoState);
        lastHydratedAt = Date.now();
      }
    }

    if (!initializedOnce || !db.users.some((u) => u.role === "super_admin")) {
      const seedResult = ensureSeededSuperAdmin(db, hashPasswordScrypt);
      if (seedResult.seeded) {
        console.log(`[Auth] Super Admin ready (${seedResult.email})`);
        dbDirty = true;
        if (connected) {
          await flushPendingMongoWrites();
        } else {
          persistDbSnapshot();
        }
      }
    }
    initializedOnce = true;
  })().finally(() => {
    initInFlight = null;
  });

  await initInFlight;
}

function uid(prefix: string): string {
  return `${prefix}_${Date.now().toString(36)}_${crypto.randomBytes(4).toString("hex")}`;
}

function todayIso(): string {
  return new Date().toISOString().slice(0, 10);
}

function bdTodayIso(): string {
  try {
    return new Intl.DateTimeFormat("en-CA", {
      timeZone: "Asia/Dhaka",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
    }).format(new Date());
  } catch {
    return todayIso();
  }
}

function isCourseAdmissionClosed(course?: JsonRow | null): boolean {
  const raw = String(course?.enrollmentLastDate || "").trim();
  if (!/^\d{4}-\d{2}-\d{2}$/.test(raw)) return false;
  return bdTodayIso() > raw;
}

function nowIso(): string {
  return new Date().toISOString();
}

function slugify(input: string): string {
  return String(input || "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 48);
}

function verifyPassword(password: string, stored?: string): boolean {
  const s = String(stored || "");
  if (!s || !password) return false;
  if (s.startsWith("scrypt$")) {
    const parts = s.split("$");
    if (parts.length !== 3) return false;
    const [, salt, hex] = parts;
    try {
      const derived = crypto.scryptSync(password, salt, 64);
      const expected = Buffer.from(hex, "hex");
      if (derived.length !== expected.length) return false;
      return crypto.timingSafeEqual(derived, expected);
    } catch {
      return false;
    }
  }
  // Legacy sha256 fallback if present
  if (s.startsWith("sha256$")) {
    const [, salt, hex] = s.split("$");
    if (!salt || !hex) return false;
    const derived = crypto.createHash("sha256").update(salt + password).digest();
    const expected = Buffer.from(hex, "hex");
    if (derived.length !== expected.length) return false;
    return crypto.timingSafeEqual(derived, expected);
  }
  return false;
}

function safeUrl(raw: unknown): string {
  const s = String(raw ?? "").trim();
  if (!s) return "";
  if (s.startsWith("/") && !s.startsWith("//")) return s;
  try {
    const u = new URL(s);
    if (u.protocol === "http:" || u.protocol === "https:") return s;
  } catch {
    // ignore
  }
  return "";
}

function computeStreak(calendar: Record<string, number> = {}) {
  const days = Object.keys(calendar)
    .filter((k) => Number(calendar[k] || 0) > 0)
    .sort();
  const totalActiveDays = days.length;
  const totalActivities = Object.values(calendar).reduce((a, b) => a + Number(b || 0), 0);
  const today = todayIso();
  const yesterday = new Date(Date.now() - 86400000).toISOString().slice(0, 10);
  const activeToday = Boolean(calendar[today] && calendar[today] > 0);

  let longestStreak = 0;
  let run = 0;
  let prevTime = 0;
  for (const d of days) {
    const t = Date.parse(d + "T00:00:00Z");
    if (prevTime && Math.round((t - prevTime) / 86400000) === 1) {
      run += 1;
    } else {
      run = 1;
    }
    if (run > longestStreak) longestStreak = run;
    prevTime = t;
  }

  let currentStreak = 0;
  let cursor = activeToday ? today : calendar[yesterday] ? yesterday : "";
  while (cursor && Number(calendar[cursor] || 0) > 0) {
    currentStreak += 1;
    const prevDate = new Date(Date.parse(cursor + "T00:00:00Z") - 86400000).toISOString().slice(0, 10);
    cursor = prevDate;
  }

  return { currentStreak, longestStreak, totalActiveDays, totalActivities, activeToday, calendar };
}

function recordStudentActivity(userId: string) {
  const u = db.users.find((x) => x.id === userId);
  if (!u) return;
  const cal: Record<string, number> = { ...(u.streakCalendar || u.streak?.calendar || {}) };
  const today = todayIso();
  cal[today] = Number(cal[today] || 0) + 1;
  u.streakCalendar = cal;
  u.streak = computeStreak(cal);
}

function sanitizeUser(u: JsonRow | undefined | null): JsonRow | null {
  if (!u) return null;
  const copy: JsonRow = { ...u };
  delete copy.passwordHash;
  const role = String(copy.role || "member");
  copy.perms = role === "super_admin" ? {} : { ...(db.perms[role] || {}) };
  copy.courseMentorOnly = role === "super_admin" ? false : db.courseMentorOnly[role] !== false;
  if (role === "student") {
    copy.streak = computeStreak(copy.streakCalendar || copy.streak?.calendar || {});
  }
  return copy;
}

function addAuditLog(userName: string, action: string, text: string) {
  db.logs.unshift({
    id: uid("log"),
    date: nowIso(),
    user: userName || "System",
    action,
    text,
  });
  if (db.logs.length > 400) db.logs = db.logs.slice(0, 400);
}

function notifyUsers(userIds: string[], text: string) {
  const unique = Array.from(new Set(userIds.filter(Boolean)));
  const date = nowIso();
  for (const uidTarget of unique) {
    db.notifications.unshift({
      id: uid("ntf"),
      userId: uidTarget,
      text,
      date,
      readBy: [],
    });
  }
  // Auto-prune notifications older than 30 days
  const cutoff = Date.now() - 30 * 86400000;
  db.notifications = db.notifications
    .filter((n) => {
      const t = Date.parse(String(n.date || ""));
      return Number.isNaN(t) || t >= cutoff;
    })
    .slice(0, 600);
}

function staffIds(): string[] {
  return db.users
    .filter((u) => u.role !== "client" && u.role !== "student" && u.status !== "inactive" && u.status !== "suspended")
    .map((u) => String(u.id));
}

function parseCookies(req: Request): Record<string, string> {
  const header = req.headers.cookie || "";
  const out: Record<string, string> = {};
  for (const part of header.split(";")) {
    const idx = part.indexOf("=");
    if (idx === -1) continue;
    const k = part.slice(0, idx).trim();
    const v = part.slice(idx + 1).trim();
    if (k) out[k] = decodeURIComponent(v);
  }
  return out;
}

function extractToken(req: Request): string {
  const auth = req.headers.authorization || "";
  if (auth.startsWith("Bearer ")) return auth.slice(7).trim();
  const cookies = parseCookies(req);
  return cookies[SESSION_COOKIE] || "";
}

function isCrossSiteHttps(req: Request): boolean {
  const proto = String(req.headers["x-forwarded-proto"] || "").split(",")[0].trim().toLowerCase();
  return ENV.NODE_ENV === "production" || ENV.IS_VERCEL || req.secure || proto === "https";
}

function setSessionCookie(req: Request, res: Response, token: string) {
  const crossSite = isCrossSiteHttps(req);
  const opts: CookieOptions & { partitioned?: boolean } = {
    httpOnly: true,
    sameSite: crossSite ? "none" : "lax",
    secure: crossSite,
    path: "/",
    maxAge: 14 * 24 * 60 * 60 * 1000,
  };
  if (crossSite) opts.partitioned = true;
  res.cookie(SESSION_COOKIE, token, opts);
}

function clearSessionCookie(req: Request, res: Response) {
  const crossSite = isCrossSiteHttps(req);
  const opts: CookieOptions & { partitioned?: boolean } = {
    httpOnly: true,
    sameSite: crossSite ? "none" : "lax",
    secure: crossSite,
    path: "/",
  };
  if (crossSite) opts.partitioned = true;
  res.clearCookie(SESSION_COOKIE, opts);
}

function createSession(userId: string): string {
  const token = crypto.randomBytes(32).toString("hex");
  db.sessions.push({
    token,
    userId,
    createdAt: nowIso(),
    expiresAt: new Date(Date.now() + 14 * 86400000).toISOString(),
  });
  if (db.sessions.length > 500) db.sessions = db.sessions.slice(-500);
  return token;
}

function getAuthUser(req: Request): JsonRow | null {
  const token = extractToken(req);
  if (!token) return null;
  const sess = db.sessions.find((s) => s.token === token);
  if (!sess) return null;
  if (sess.expiresAt && Date.parse(String(sess.expiresAt)) < Date.now()) {
    db.sessions = db.sessions.filter((s) => s.token !== token);
    saveDb();
    return null;
  }
  const user = db.users.find((u) => u.id === sess.userId);
  if (!user || user.status === "blocked" || user.status === "suspended" || user.status === "inactive") {
    return null;
  }
  return user;
}

function userCan(user: JsonRow | null, mod: string, act: string): boolean {
  if (!user) return false;
  if (user.role === "super_admin") return true;
  const p = db.perms[String(user.role || "")]?.[mod] || "";
  return p.includes(act);
}

interface AuthedRequest extends Request {
  user?: JsonRow;
}

function requireAuth(req: AuthedRequest, res: Response, next: NextFunction) {
  const user = getAuthUser(req);
  if (!user) {
    res.status(401).json({ ok: false, error: "Please sign in to continue." });
    return;
  }
  req.user = user;
  next();
}

function requireStaff(req: AuthedRequest, res: Response, next: NextFunction) {
  const user = getAuthUser(req);
  if (!user) {
    res.status(401).json({ ok: false, error: "Authentication required." });
    return;
  }
  if (user.role === "client" || user.role === "student") {
    res.status(403).json({ ok: false, error: "Staff access required." });
    return;
  }
  req.user = user;
  next();
}

function requirePerm(mod: string, act: string) {
  return (req: AuthedRequest, res: Response, next: NextFunction) => {
    const user = getAuthUser(req);
    if (!user) {
      res.status(401).json({ ok: false, error: "Authentication required." });
      return;
    }
    if (!userCan(user, mod, act)) {
      res.status(403).json({ ok: false, error: "You do not have permission for this action." });
      return;
    }
    req.user = user;
    next();
  };
}

function computeMonthlyFinance() {
  const months: { month: string; label: string; ym: string; income: number; expense: number }[] = [];
  const now = new Date();
  for (let i = 5; i >= 0; i--) {
    const d = new Date(now.getFullYear(), now.getMonth() - i, 1);
    const ym = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`;
    const label = d.toLocaleString("en-US", { month: "short" });
    const income = db.payments
      .filter((p) => p.status === "verified" && String(p.date || "").startsWith(ym))
      .reduce((s, p) => s + Number(p.amount || 0), 0);
    const expense = db.expenses
      .filter((e) => String(e.date || "").startsWith(ym))
      .reduce((s, e) => s + Number(e.amount || 0), 0);
    months.push({ month: label, label, ym, income, expense });
  }
  return months;
}

function syncOrderToClientProject(order: JsonRow) {
  if (!order || order.userRole !== "client") return;
  const activeStatuses = new Set(["approved", "in_progress", "completed"]);
  if (!activeStatuses.has(String(order.status || ""))) return;

  const mapProjStatus = (st: string) => {
    if (st === "completed") return "completed";
    if (st === "in_progress") return "in_progress";
    return "in_progress";
  };

  let proj = db.projects.find((p) => p.orderId === order.id);
  const progressVal =
    order.status === "completed" ? 100 : Math.max(0, Math.min(100, Number(order.progress || (order.status === "approved" ? 15 : 0))));
  const descParts = [
    order.adminDescription || order.notes || "",
    order.websiteType ? `Website Type: ${order.websiteType}` : "",
    order.liveUrl ? `Live URL: ${order.liveUrl}` : "",
    order.previewUrl ? `Preview URL: ${order.previewUrl}` : "",
  ].filter(Boolean);

  if (proj) {
    proj.title = order.title || proj.title;
    proj.status = mapProjStatus(String(order.status));
    proj.progress = progressVal;
    if (order.budget) proj.budget = Number(order.budget);
    if (order.deliveryDate) proj.deadline = order.deliveryDate;
    if (descParts.length) proj.description = descParts.join("\n");
    proj.stage = order.stage || proj.stage || "Order Received";
    proj.liveUrl = order.liveUrl || "";
    proj.previewUrl = order.previewUrl || "";
    proj.figmaUrl = order.figmaUrl || "";
    proj.adminPanelUrl = order.adminPanelUrl || "";
    proj.repoUrl = order.repoUrl || "";
    proj.extraLinks = Array.isArray(order.extraLinks) ? order.extraLinks : [];
    proj.adminDescription = order.adminDescription || "";
  } else {
    const newProj: JsonRow = {
      id: uid("prj"),
      orderId: order.id,
      orderNumber: order.number || "",
      title: order.title || "Website Project",
      description: descParts.join("\n") || "Created automatically from approved client order.",
      clientId: order.userId,
      managerId: db.users.find((u) => u.role === "super_admin" || u.role === "pm")?.id || "",
      members: [],
      category: order.category || order.websiteType || "Web Development",
      priority: "high",
      budget: Number(order.budget || 0),
      startDate: todayIso(),
      deadline: order.deliveryDate || "",
      status: mapProjStatus(String(order.status)),
      progress: progressVal,
      stage: order.stage || "Order Received",
      liveUrl: order.liveUrl || "",
      previewUrl: order.previewUrl || "",
      figmaUrl: order.figmaUrl || "",
      adminPanelUrl: order.adminPanelUrl || "",
      repoUrl: order.repoUrl || "",
      extraLinks: Array.isArray(order.extraLinks) ? order.extraLinks : [],
      adminDescription: order.adminDescription || "",
      archived: false,
      milestones: [
        { id: uid("ms"), title: "Requirement & Planning", done: true },
        { id: uid("ms"), title: "UI/UX Design & Approval", done: progressVal >= 40 },
        { id: uid("ms"), title: "Development & Testing", done: progressVal >= 75 },
        { id: uid("ms"), title: "Launch & Handover", done: progressVal >= 100 },
      ],
      revisions: [],
    };
    db.projects.unshift(newProj);
    order.projectId = newProj.id;
  }
}

function buildLeaderboard() {
  const students = db.users.filter((u) => u.role === "student" && u.status !== "suspended");
  const rows = students.map((u) => {
    const progs = db.studentProgress.filter((p) => p.userId === u.id);
    const enrolledCount = progs.length;
    const completedLessons = progs.reduce(
      (s, p) => s + (Array.isArray(p.completedLessons) ? p.completedLessons.length : 0),
      0
    );
    const totalXp = progs.reduce((s, p) => s + Number(p.xp || 0), 0);
    const mcqQuizzesTaken = progs.reduce((s, p) => {
      const qs = p.quizAttempts && typeof p.quizAttempts === "object" ? Object.values(p.quizAttempts) : [];
      return s + qs.length;
    }, 0);
    const mcqCorrect = progs.reduce((s, p) => {
      const qs = p.quizAttempts && typeof p.quizAttempts === "object" ? Object.values(p.quizAttempts) : [];
      return s + qs.reduce((acc: number, q: any) => acc + Number(q?.correctCount || 0), 0);
    }, 0);
    const mcqTotal = progs.reduce((s, p) => {
      const qs = p.quizAttempts && typeof p.quizAttempts === "object" ? Object.values(p.quizAttempts) : [];
      return s + qs.reduce((acc: number, q: any) => acc + Number(q?.totalQuestions || 0), 0);
    }, 0);
    const streak = computeStreak(u.streakCalendar || u.streak?.calendar || {});
    const stSettings = u.studentSettings || {};
    return {
      id: u.id,
      userId: u.id,
      name: stSettings.anonymousLeaderboard ? "Anonymous Learner" : u.name,
      photo: stSettings.anonymousLeaderboard ? "" : u.photo || "",
      studentCode: u.studentCode || "",
      anonymous: Boolean(stSettings.anonymousLeaderboard),
      profileSlug: stSettings.publicProfileVisible !== false && u.publicProfileStatus === "approved" ? u.profileSlug || "" : "",
      track: u.department || u.position || "Full-Stack Web",
      xp: totalXp,
      completedLessons,
      enrolledCount,
      quizzesTaken: mcqQuizzesTaken,
      totalCorrect: mcqCorrect,
      totalQuestions: mcqTotal,
      accuracyPct: mcqTotal > 0 ? Math.round((mcqCorrect / mcqTotal) * 100) : 0,
      mcqCorrect,
      mcqTotal,
      currentStreak: streak.currentStreak,
      longestStreak: streak.longestStreak,
      activeDays: streak.totalActiveDays,
      totalActiveDays: streak.totalActiveDays,
      hidden: Boolean(stSettings.hideFromLeaderboard),
    };
  });

  rows.sort((a, b) => b.xp - a.xp || b.completedLessons - a.completedLessons || b.currentStreak - a.currentStreak);
  return rows.map((r, idx) => ({ ...r, rank: idx + 1 }));
}

function buildMcqLeaderboard(courseId?: string) {
  const students = db.users.filter((u) => u.role === "student" && u.status !== "suspended");
  const rows: any[] = [];
  for (const u of students) {
    const progs = courseId
      ? db.studentProgress.filter((p) => p.userId === u.id && String(p.courseId) === String(courseId))
      : db.studentProgress.filter((p) => p.userId === u.id);
    if (progs.length === 0) continue;

    let quizzesTaken = 0;
    let totalCorrect = 0;
    let totalQuestions = 0;
    for (const p of progs) {
      const qs = p.quizAttempts && typeof p.quizAttempts === "object" ? Object.values(p.quizAttempts) : [];
      quizzesTaken += qs.length;
      for (const q of qs as any[]) {
        totalCorrect += Number(q?.correctCount || 0);
        totalQuestions += Number(q?.totalQuestions || 0);
      }
    }
    if (quizzesTaken <= 0) continue;

    const stSettings = u.studentSettings || {};
    rows.push({
      id: u.id,
      userId: u.id,
      courseId: courseId || "",
      name: stSettings.anonymousLeaderboard ? "Anonymous Learner" : u.name,
      photo: stSettings.anonymousLeaderboard ? "" : u.photo || "",
      studentCode: u.studentCode || "",
      anonymous: Boolean(stSettings.anonymousLeaderboard),
      track: u.department || u.position || "Full-Stack Web",
      quizzesTaken,
      totalCorrect,
      totalQuestions,
      accuracyPct: totalQuestions > 0 ? Math.round((totalCorrect / totalQuestions) * 100) : 0,
      hidden: Boolean(stSettings.hideFromLeaderboard),
    });
  }

  rows.sort(
    (a, b) =>
      b.totalCorrect - a.totalCorrect ||
      b.accuracyPct - a.accuracyPct ||
      b.quizzesTaken - a.quizzesTaken
  );
  return rows.map((r, idx) => ({ ...r, mcqRank: idx + 1 }));
}

function signVideoTicket(payload: string, exp: number): string {
  return crypto
    .createHmac("sha256", ENV.VIDEO_TICKET_SECRET)
    .update(`${payload}|${exp}`)
    .digest("hex");
}

function isVercelBlobUrl(raw: string): boolean {
  try {
    const u = new URL(raw);
    return u.protocol === "https:" && u.hostname.endsWith(".blob.vercel-storage.com");
  } catch {
    return false;
  }
}

function verifyVideoTicket(payload: string, exp: number, sig: string): boolean {
  if (!Number.isFinite(exp) || exp <= Date.now() || !sig) return false;
  try {
    const expected = signVideoTicket(payload, exp);
    const a = Buffer.from(sig, "hex");
    const b = Buffer.from(expected, "hex");
    return a.length > 0 && a.length === b.length && crypto.timingSafeEqual(a, b);
  } catch {
    return false;
  }
}

function isCourseGuardConfigured(): boolean {
  return Boolean(ENV.COURSE_ACTION_PASSCODE || db.courseActionPasscodeHash);
}

function verifyCourseGuardPassword(input: string): boolean {
  const pass = String(input || "").trim();
  if (!pass) return false;
  if (ENV.COURSE_ACTION_PASSCODE) {
    const a = Buffer.from(pass);
    const b = Buffer.from(ENV.COURSE_ACTION_PASSCODE);
    return a.length === b.length && crypto.timingSafeEqual(a, b);
  }
  return verifyPassword(pass, db.courseActionPasscodeHash);
}

export function createApp(options: { apiOnly?: boolean } = {}) {
  const app = express();
  app.set("trust proxy", 1);

  app.use(buildHelmetMiddleware());
  app.use(buildCorsMiddleware());
  app.use(express.json({ limit: "25mb" }));
  app.use(express.urlencoded({ extended: true, limit: "25mb" }));
  app.use(sanitizeNoSqlInput);
  app.use("/api", apiRateLimiter);

  // Ensure MongoDB connection + hydration + Super Admin seed before API routes,
  // and flush any pending database writes to MongoDB before sending JSON responses.
  app.use("/api", async (_req, res, next) => {
    try {
      await ensureServerlessReady();
    } catch (err) {
      next(err);
      return;
    }
    const origJson = res.json.bind(res);
    res.json = ((body: any) => {
      if (dbDirty && (isMongoActive() || ENV.MONGODB_URI)) {
        flushPendingMongoWrites()
          .catch((err) => console.error("[DB] Flush error:", err))
          .finally(() => origJson(body));
        return res;
      }
      return origJson(body);
    }) as typeof res.json;
    next();
  });

  if (options.apiOnly || ENV.IS_VERCEL || process.env.API_ONLY === "true") {
    app.get("/", (_req, res) => {
      res.json({
        ok: true,
        service: "Web Learn Shop API",
        database: isMongoActive() ? "mongodb" : "local-fallback",
        timestamp: nowIso(),
      });
    });
  }

  // =========================================================================
  // HEALTH & SETUP STATUS (Super Admin Registration Permanently Disabled)
  // =========================================================================
  app.get("/api/health", (_req, res) => {
    res.json({
      ok: true,
      database: isMongoActive() ? "mongodb" : "local-fallback",
      timestamp: nowIso(),
    });
  });

  app.get("/api/setup/status", (_req, res) => {
    res.json({
      claimed: true,
      mongoActive: isMongoActive(),
      seededSuperAdmin: db.users.some((u) => u.role === "super_admin"),
    });
  });

  app.post("/api/setup/claim", (_req, res) => {
    res.status(403).json({
      ok: false,
      error: "Super Admin registration is disabled. Super Admin is provisioned directly in the database.",
    });
  });

  // =========================================================================
  // AUTHENTICATION & ACCOUNT MANAGEMENT
  // =========================================================================
  app.post("/api/login", authRateLimiter, validateBody(loginSchema), (req, res) => {
    const rawId = String(req.body.identifier || req.body.username || req.body.email || "").trim().toLowerCase();
    const password = String(req.body.password || "");

    const user = db.users.find(
      (u) =>
        String(u.email || "").toLowerCase() === rawId ||
        String(u.username || "").toLowerCase() === rawId
    );
    if (!user || !verifyPassword(password, user.passwordHash)) {
      res.status(401).json({ ok: false, error: "Invalid email/username or password." });
      return;
    }
    if (user.status === "pending") {
      res.status(403).json({ ok: false, error: "Your account is awaiting admin approval." });
      return;
    }
    if (user.status === "blocked" || user.status === "suspended" || user.status === "inactive") {
      const reason = user.suspendedReason ? ` Reason: ${user.suspendedReason}` : "";
      res.status(403).json({ ok: false, error: `Your account is ${user.status}.${reason}` });
      return;
    }

    const token = createSession(String(user.id));
    user.loginHistory = [
      { date: nowIso(), ip: req.ip || "", ua: String(req.headers["user-agent"] || "").slice(0, 120) },
      ...(Array.isArray(user.loginHistory) ? user.loginHistory : []),
    ].slice(0, 20);
    if (user.role === "student") {
      recordStudentActivity(String(user.id));
    }
    saveDb();
    setSessionCookie(req, res, token);
    res.json({ ok: true, token, user: sanitizeUser(user) });
  });

  app.post("/api/logout", (req, res) => {
    const token = extractToken(req);
    if (token) {
      db.sessions = db.sessions.filter((s) => s.token !== token);
      saveDb();
    }
    clearSessionCookie(req, res);
    res.json({ ok: true });
  });

  app.post("/api/logout-all", requireAuth, (req: AuthedRequest, res) => {
    db.sessions = db.sessions.filter((s) => s.userId !== req.user!.id);
    saveDb();
    clearSessionCookie(req, res);
    res.json({ ok: true });
  });

  app.get("/api/me", (req, res) => {
    const user = getAuthUser(req);
    if (!user) {
      res.status(401).json({ ok: false, error: "Not authenticated." });
      return;
    }
    res.json(sanitizeUser(user));
  });

  app.post("/api/client/register", authRateLimiter, validateBody(registerSchema), (req, res) => {
    const accountType = req.body.accountType === "student" || req.body.role === "student" ? "student" : "client";
    const email = String(req.body.email || "").trim().toLowerCase();
    const name = String(req.body.name || "").trim();
    const password = String(req.body.password || "");
    const phone = String(req.body.phone || "").trim();
    const company = String(req.body.company || "").trim();

    if (password.length < 8) {
      res.status(400).json({ ok: false, error: "Password must be at least 8 characters." });
      return;
    }
    if (db.users.some((u) => String(u.email || "").toLowerCase() === email)) {
      res.status(409).json({ ok: false, error: "An account with this email already exists." });
      return;
    }

    const baseUser = slugify(name) || "user";
    let username = baseUser;
    let n = 1;
    while (db.users.some((u) => String(u.username || "").toLowerCase() === username)) {
      username = `${baseUser}${++n}`;
    }

    const user: JsonRow = {
      id: uid(accountType === "student" ? "stu" : "cli"),
      username,
      name,
      email,
      phone,
      company: accountType === "client" ? company : "",
      photo: "",
      skills: [],
      experience: "",
      portfolio: "",
      social: {},
      position: accountType === "student" ? "Student" : "Client",
      department: accountType === "student" ? "Web Academy" : "Client",
      status: "active",
      role: accountType,
      joined: todayIso(),
      showOnSite: false,
      profileSlug: accountType === "student" ? username : "",
      publicProfileStatus: "none",
      studentSettings:
        accountType === "student"
          ? {
              publicProfileVisible: true,
              hideFromLeaderboard: false,
              anonymousLeaderboard: false,
              showEmail: false,
              showPhone: false,
              showCourseStatsOnProfile: true,
              showCredentialsOnProfile: true,
              openToWork: true,
              courseNotifications: true,
              dailyStudyReminder: true,
            }
          : undefined,
      passwordHash: hashPasswordScrypt(password),
      loginHistory: [{ date: nowIso(), ip: req.ip || "" }],
    };
    db.users.unshift(user);
    const token = createSession(String(user.id));
    addAuditLog(name, "register", `New ${accountType} registered (${email})`);
    notifyUsers(staffIds(), `New ${accountType} registered: ${name} (${email})`);
    saveDb();
    setSessionCookie(req, res, token);
    res.status(201).json({ ok: true, token, user: sanitizeUser(user) });
  });

  app.get("/api/invite/:token", (req, res) => {
    const inv = db.invites.find((i) => i.token === req.params.token);
    if (!inv || (inv.expiresAt && Date.parse(String(inv.expiresAt)) < Date.now())) {
      res.status(404).json({ ok: false, error: "Invalid or expired invite link." });
      return;
    }
    const user = db.users.find((u) => u.id === inv.userId);
    if (!user) {
      res.status(404).json({ ok: false, error: "Invited account not found." });
      return;
    }
    res.json({ name: user.name, email: user.email });
  });

  app.post("/api/invite/:token", authRateLimiter, (req, res) => {
    const inv = db.invites.find((i) => i.token === req.params.token);
    if (!inv || (inv.expiresAt && Date.parse(String(inv.expiresAt)) < Date.now())) {
      res.status(404).json({ ok: false, error: "Invalid or expired invite link." });
      return;
    }
    const password = String(req.body?.password || "");
    if (password.length < 8) {
      res.status(400).json({ ok: false, error: "Password must be at least 8 characters." });
      return;
    }
    const user = db.users.find((u) => u.id === inv.userId);
    if (!user) {
      res.status(404).json({ ok: false, error: "User not found." });
      return;
    }
    user.passwordHash = hashPasswordScrypt(password);
    user.status = "active";
    db.invites = db.invites.filter((i) => i.token !== req.params.token);
    addAuditLog(user.name, "invite_accept", `${user.name} activated their workspace account`);
    saveDb();
    res.json({ ok: true });
  });

  app.put("/api/profile", requireAuth, (req: AuthedRequest, res) => {
    const u = req.user!;
    const allowed = [
      "name",
      "phone",
      "photo",
      "bio",
      "skills",
      "experience",
      "portfolio",
      "social",
      "company",
      "address",
      "whatsapp",
      "cvUrl",
      "position",
      "department",
      "firstName",
      "lastName",
      "page",
      "experiences",
      "projects",
      "education",
      "certificates",
      "profileSlug",
    ];
    for (const k of allowed) {
      if (req.body[k] !== undefined) {
        if (k === "profileSlug") {
          const slug = slugify(String(req.body[k] || ""));
          if (slug && db.users.some((x) => x.id !== u.id && x.profileSlug === slug)) {
            res.status(409).json({ ok: false, error: "That public profile URL slug is already taken." });
            return;
          }
          u.profileSlug = slug;
        } else {
          u[k] = req.body[k];
        }
      }
    }
    saveDb();
    res.json(sanitizeUser(u));
  });

  app.post("/api/password", requireAuth, (req: AuthedRequest, res) => {
    const u = req.user!;
    const current = String(req.body?.current || "");
    const next = String(req.body?.password || "");
    if (!verifyPassword(current, u.passwordHash)) {
      res.status(400).json({ ok: false, error: "Current password is incorrect." });
      return;
    }
    if (next.length < 8) {
      res.status(400).json({ ok: false, error: "New password must be at least 8 characters." });
      return;
    }
    u.passwordHash = hashPasswordScrypt(next);
    saveDb();
    res.json({ ok: true });
  });

  // =========================================================================
  // PUBLIC CONTENT, SETTINGS, TEAM, CONTACT, APPLICATIONS, PUBLIC PROFILES
  // =========================================================================
  app.get("/api/content", (_req, res) => {
    res.json(db.content || {});
  });

  app.put("/api/content", requirePerm("settings", "u"), (req: AuthedRequest, res) => {
    db.content = { ...(db.content || {}), ...(req.body || {}) };
    addAuditLog(req.user!.name, "content_update", "Updated website content");
    saveDb();
    res.json(db.content);
  });

  app.get("/api/settings", (_req, res) => {
    res.json(db.settings || {});
  });

  app.put("/api/settings", requirePerm("settings", "u"), (req: AuthedRequest, res) => {
    db.settings = { ...(db.settings || {}), ...(req.body || {}) };
    addAuditLog(req.user!.name, "settings_update", "Updated website settings");
    saveDb();
    res.json(db.settings);
  });

  app.get("/api/team", (_req, res) => {
    const team = db.users
      .filter((u) => u.role !== "client" && u.role !== "student" && u.role !== "super_admin" && u.status === "active" && u.showOnSite !== false)
      .map((u) => sanitizeUser(u));
    res.json(team);
  });

  app.get("/api/team/:id", (req, res) => {
    const id = String(req.params.id || "");
    const member = db.users.find(
      (u) =>
        (u.id === id || u.username === id) &&
        u.role !== "client" &&
        u.role !== "student" &&
        u.role !== "super_admin" &&
        u.status === "active"
    );
    if (!member) {
      res.status(404).json({ ok: false, error: "Team member not found." });
      return;
    }
    res.json(sanitizeUser(member));
  });

  app.get("/api/public-profile/:slug", (req, res) => {
    const slug = String(req.params.slug || "").trim().toLowerCase();
    const user = db.users.find(
      (u) =>
        u.status === "active" &&
        (String(u.profileSlug || "").trim().toLowerCase() === slug ||
          String(u.username || "").trim().toLowerCase() === slug ||
          String(u.id || "").trim().toLowerCase() === slug)
    );
    if (!user) {
      res.status(404).json({ ok: false, error: "Student profile not found." });
      return;
    }
    const viewer = getAuthUser(req);
    const isOwnerOrStaff = Boolean(
      viewer && (viewer.id === user.id || (viewer.role !== "client" && viewer.role !== "student"))
    );
    if (!isOwnerOrStaff) {
      if (user.studentSettings?.publicProfileVisible === false) {
        res.status(403).json({ ok: false, error: "This student has hidden their public profile." });
        return;
      }
      if (user.role === "student" && user.publicProfileStatus === "pending") {
        res.status(403).json({ ok: false, error: "This portfolio is waiting for admin approval." });
        return;
      }
      if (user.role === "student" && user.publicProfileStatus !== "approved") {
        res.status(403).json({ ok: false, error: "This student profile is not published yet." });
        return;
      }
    }
    const progs = db.studentProgress.filter((p) => p.userId === user.id);
    const lb = buildLeaderboard();
    const myRank = lb.find((r) => r.userId === user.id);
    const sanitized = sanitizeUser(user)!;
    if (!isOwnerOrStaff) {
      if (!user.studentSettings?.showEmail && user.page?.showEmail !== true) sanitized.email = "";
      if (!user.studentSettings?.showPhone && user.page?.showPhone !== true) {
        sanitized.phone = "";
        sanitized.whatsapp = "";
      }
    }
    const stats = {
      enrolledCount: progs.length,
      completedLessons: progs.reduce((s, p) => s + (Array.isArray(p.completedLessons) ? p.completedLessons.length : 0), 0),
      totalXp: progs.reduce((s, p) => s + Number(p.xp || 0), 0),
      rank: myRank?.rank || lb.length + 1,
    };
    const courses = progs.map((p) => {
      const c = db.courses.find((x) => x.id === p.courseId);
      return {
        id: p.courseId,
        title: c?.title || "Course",
        track: c?.track || "",
        completedCount: Array.isArray(p.completedLessons) ? p.completedLessons.length : 0,
        totalLessons: Array.isArray(c?.lessons) ? c.lessons.length : 0,
        xp: Number(p.xp || 0),
      };
    });
    res.json({
      ...sanitized,
      user: sanitized,
      stats,
      courses,
    });
  });

  app.post("/api/contact", publicFormRateLimiter, validateBody(contactSchema), (req, res) => {
    const item = {
      id: uid("cnt"),
      name: req.body.name,
      email: req.body.email,
      message: req.body.message,
      date: nowIso(),
    };
    db.contacts.unshift(item);
    notifyUsers(staffIds(), `New contact inquiry from ${item.name}`);
    saveDb();
    res.status(201).json({ ok: true, contact: item });
  });

  app.post("/api/apply", publicFormRateLimiter, (req, res) => {
    const name = String(req.body?.name || "").trim();
    const email = String(req.body?.email || "").trim().toLowerCase();
    if (!name || !email) {
      res.status(400).json({ ok: false, error: "Name and email are required." });
      return;
    }
    const ref = `APP-${Math.floor(100000 + Math.random() * 900000)}`;
    const appRow: JsonRow = {
      ...req.body,
      id: uid("app"),
      ref,
      name,
      email,
      status: "pending",
      date: nowIso(),
    };
    db.applications.unshift(appRow);
    notifyUsers(staffIds(), `New team application: ${name} (${appRow.position || "Applicant"})`);
    saveDb();
    res.status(201).json({ ok: true, ref, application: appRow });
  });

  app.get("/api/apply/status", (req, res) => {
    const ref = String(req.query.ref || "").trim().toUpperCase();
    const email = String(req.query.email || "").trim().toLowerCase();
    const found = db.applications.find(
      (a) => String(a.ref || "").toUpperCase() === ref && String(a.email || "").toLowerCase() === email
    );
    if (!found) {
      res.status(404).json({ ok: false, error: "No application found with that Reference ID and email." });
      return;
    }
    res.json({
      ref: found.ref,
      name: found.name,
      position: found.position,
      department: found.department,
      status: found.status,
      date: found.date,
    });
  });

  // =========================================================================
  // DASHBOARD, STATS, PORTAL, SEARCH, NOTIFICATIONS, UNREAD, REPORTS, ROLES
  // =========================================================================
  app.get("/api/stats", requireStaff, (_req, res) => {
    const totalMembers = db.users.filter((u) => u.role !== "client" && u.role !== "student").length;
    const clients = db.users.filter((u) => u.role === "client");
    const totalRevenue = db.payments
      .filter((p) => p.status === "verified")
      .reduce((s, p) => s + Number(p.amount || 0), 0);
    const pendingPayments = db.invoices.reduce((s, inv) => s + Math.max(0, Number(inv.due ?? (Number(inv.amount || 0) - Number(inv.paid || 0)))), 0);
    res.json({
      totalMembers,
      totalClients: clients.length,
      pendingClients: clients.filter((c) => c.status === "pending").length,
      totalProjects: db.projects.length,
      activeProjects: db.projects.filter((p) => p.status !== "completed" && !p.archived).length,
      completedProjects: db.projects.filter((p) => p.status === "completed").length,
      pendingTasks: db.tasks.filter((t) => t.status !== "done" && t.status !== "completed").length,
      pendingApplications: db.applications.filter((a) => a.status === "pending").length,
      pendingTickets: db.tickets.filter((t) => t.status !== "resolved" && t.status !== "closed").length,
      pendingPublicProfiles: db.users.filter((u) => u.role === "student" && u.publicProfileStatus === "pending").length,
      totalRevenue,
      pendingPayments,
      monthly: computeMonthlyFinance(),
      activities: db.logs.slice(0, 12),
    });
  });

  app.get("/api/portal", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const myProjects = db.projects.filter((p) => p.clientId === me.id);
    const myInvoices = db.invoices.filter((i) => i.clientId === me.id);
    const pendingPayments = myInvoices.reduce(
      (s, inv) => s + Math.max(0, Number(inv.due ?? (Number(inv.amount || 0) - Number(inv.paid || 0)))),
      0
    );
    const upcoming = myProjects
      .filter((p) => p.deadline && p.status !== "completed")
      .sort((a, b) => String(a.deadline).localeCompare(String(b.deadline)))
      .slice(0, 5);
    res.json({
      total: myProjects.length,
      active: myProjects.filter((p) => p.status !== "completed" && !p.archived).length,
      completed: myProjects.filter((p) => p.status === "completed").length,
      pendingPayments,
      projects: myProjects,
      upcoming,
    });
  });

  app.get("/api/search", requireAuth, (req: AuthedRequest, res) => {
    const q = String(req.query.q || "").trim().toLowerCase();
    if (!q) {
      res.json({ results: [] });
      return;
    }
    const me = req.user!;
    const isClient = me.role === "client";
    const results: JsonRow[] = [];

    for (const p of db.projects) {
      if (isClient && p.clientId !== me.id) continue;
      if (`${p.title || ""} ${p.category || ""}`.toLowerCase().includes(q)) {
        results.push({ type: "project", id: p.id, title: p.title, subtitle: p.status, tab: "projects" });
      }
    }
    if (!isClient) {
      for (const t of db.tasks) {
        if (`${t.title || ""} ${t.description || ""}`.toLowerCase().includes(q)) {
          results.push({ type: "task", id: t.id, title: t.title, subtitle: t.status, tab: "tasks" });
        }
      }
    }
    for (const inv of db.invoices) {
      if (isClient && inv.clientId !== me.id) continue;
      if (`${inv.number || ""} ${inv.note || ""}`.toLowerCase().includes(q)) {
        results.push({ type: "invoice", id: inv.id, title: inv.number, subtitle: inv.status, tab: isClient ? "billing" : "finance" });
      }
    }
    for (const o of db.orders) {
      if (isClient && o.userId !== me.id) continue;
      if (`${o.number || ""} ${o.title || ""}`.toLowerCase().includes(q)) {
        results.push({ type: "order", id: o.id, title: `${o.number || ""} ${o.title || ""}`.trim(), subtitle: o.status, tab: isClient ? "order" : "orders" });
      }
    }
    res.json({ results: results.slice(0, 12) });
  });

  app.get("/api/notifications", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const items = db.notifications
      .filter((n) => n.userId === me.id)
      .map((n) => ({
        ...n,
        read: Array.isArray(n.readBy) ? n.readBy.includes(me.id) : Boolean(n.read),
      }));
    const unread = items.filter((i) => !i.read).length;
    res.json({ unread, total: items.length, items: items.slice(0, 40) });
  });

  app.post("/api/notifications/read", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    for (const n of db.notifications) {
      if (n.userId === me.id) {
        if (!Array.isArray(n.readBy)) n.readBy = [];
        if (!n.readBy.includes(me.id)) n.readBy.push(me.id);
        n.read = true;
      }
    }
    saveDb();
    res.json({ ok: true });
  });

  app.get("/api/unread", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const counts: Record<string, number> = {};
    for (const m of db.messages) {
      if (m.to === me.id && !m.read) {
        const fromId = String(m.from || "");
        counts[fromId] = (counts[fromId] || 0) + 1;
      }
    }
    res.json(counts);
  });

  app.get("/api/reports", requirePerm("reports", "r"), (_req, res) => {
    const totalIncome = db.payments.filter((p) => p.status === "verified").reduce((s, p) => s + Number(p.amount || 0), 0);
    const totalExpense = db.expenses.reduce((s, e) => s + Number(e.amount || 0), 0);
    res.json({
      totalProjects: db.projects.length,
      completedProjects: db.projects.filter((p) => p.status === "completed").length,
      totalClients: db.users.filter((u) => u.role === "client").length,
      totalStudents: db.users.filter((u) => u.role === "student").length,
      totalMembers: db.users.filter((u) => u.role !== "client" && u.role !== "student").length,
      totalOrders: db.orders.length,
      totalIncome,
      totalExpense,
      netProfit: totalIncome - totalExpense,
    });
  });

  app.get("/api/logs", requirePerm("reports", "r"), (_req, res) => {
    res.json(db.logs.slice(0, 150));
  });

  app.get("/api/roles", requireAuth, (_req, res) => {
    res.json({
      modules: MODULES,
      perms: db.perms,
      courseMentorOnly: db.courseMentorOnly,
    });
  });

  app.put("/api/roles", requireAuth, (req: AuthedRequest, res) => {
    if (req.user!.role !== "super_admin") {
      res.status(403).json({ ok: false, error: "Only Super Admin can update role permissions." });
      return;
    }
    if (req.body?.perms && typeof req.body.perms === "object") {
      db.perms = { ...db.perms, ...req.body.perms };
    }
    if (req.body?.courseMentorOnly && typeof req.body.courseMentorOnly === "object") {
      db.courseMentorOnly = { ...db.courseMentorOnly, ...req.body.courseMentorOnly };
    }
    addAuditLog(req.user!.name, "roles_update", "Updated role permissions matrix");
    saveDb();
    res.json({ ok: true, perms: db.perms, courseMentorOnly: db.courseMentorOnly });
  });

  // =========================================================================
  // MEMBERS, RECRUITMENT, NOTICES, CONTACT INBOX
  // =========================================================================
  app.get("/api/members", requireStaff, (_req, res) => {
    const members = db.users
      .filter((u) => u.role !== "client" && u.role !== "student")
      .map((u) => sanitizeUser(u));
    res.json(members);
  });

  app.post("/api/members", requirePerm("members", "c"), (req: AuthedRequest, res) => {
    const email = String(req.body?.email || "").trim().toLowerCase();
    const name = String(req.body?.name || "").trim();
    if (!name || !email) {
      res.status(400).json({ ok: false, error: "Name and email are required." });
      return;
    }
    if (db.users.some((u) => String(u.email || "").toLowerCase() === email)) {
      res.status(409).json({ ok: false, error: "Email already in use." });
      return;
    }
    const requestedRole = String(req.body?.role || "member");
    if (requestedRole === "super_admin") {
      res.status(403).json({ ok: false, error: "Cannot create Super Admin from UI." });
      return;
    }
    const tempPass = String(req.body?.password || crypto.randomBytes(6).toString("hex"));
    const member: JsonRow = {
      id: uid("mem"),
      username: slugify(String(req.body?.username || name)) || uid("u"),
      name,
      email,
      phone: String(req.body?.phone || ""),
      photo: String(req.body?.photo || ""),
      skills: Array.isArray(req.body?.skills) ? req.body.skills : [],
      experience: String(req.body?.experience || ""),
      portfolio: String(req.body?.portfolio || ""),
      social: req.body?.social || {},
      position: String(req.body?.position || "Team Member"),
      department: String(req.body?.department || "Engineering"),
      status: "active",
      role: requestedRole,
      joined: todayIso(),
      showOnSite: req.body?.showOnSite !== false,
      passwordHash: hashPasswordScrypt(tempPass),
    };
    db.users.push(member);
    addAuditLog(req.user!.name, "member_create", `Added team member ${name}`);
    saveDb();
    res.status(201).json(sanitizeUser(member));
  });

  app.put("/api/members/:id", requireAuth, (req: AuthedRequest, res) => {
    const target = db.users.find((u) => u.id === req.params.id);
    if (!target) {
      res.status(404).json({ ok: false, error: "Member not found." });
      return;
    }
    const isSelf = req.user!.id === target.id;
    if (!isSelf && !userCan(req.user!, "members", "u")) {
      res.status(403).json({ ok: false, error: "Permission denied." });
      return;
    }
    const patch = { ...(req.body || {}) };
    delete patch.id;
    delete patch.passwordHash;
    if (patch.role === "super_admin" && target.role !== "super_admin") {
      delete patch.role;
    }
    if (patch.password && String(patch.password).length >= 8 && (req.user!.role === "super_admin" || !isSelf)) {
      target.passwordHash = hashPasswordScrypt(String(patch.password));
    }
    delete patch.password;
    Object.assign(target, patch);
    saveDb();
    res.json(sanitizeUser(target));
  });

  app.delete("/api/members/:id", requirePerm("members", "d"), (req: AuthedRequest, res) => {
    const target = db.users.find((u) => u.id === req.params.id);
    if (!target) {
      res.status(404).json({ ok: false, error: "Member not found." });
      return;
    }
    if (target.role === "super_admin") {
      res.status(403).json({ ok: false, error: "Super Admin cannot be deleted." });
      return;
    }
    db.users = db.users.filter((u) => u.id !== target.id);
    db.sessions = db.sessions.filter((s) => s.userId !== target.id);
    addAuditLog(req.user!.name, "member_delete", `Removed team member ${target.name}`);
    saveDb();
    res.json({ ok: true });
  });

  app.get("/api/applications", requirePerm("recruitment", "r"), (_req, res) => {
    res.json(db.applications);
  });

  app.post("/api/applications/:id/:action", requirePerm("recruitment", "u"), (req: AuthedRequest, res) => {
    const appItem = db.applications.find((a) => a.id === req.params.id);
    if (!appItem) {
      res.status(404).json({ ok: false, error: "Application not found." });
      return;
    }
    const action = req.params.action;
    if (action === "shortlist") {
      appItem.status = "shortlisted";
      saveDb();
      res.json({ ok: true, application: appItem });
      return;
    }
    if (action === "reject") {
      appItem.status = "rejected";
      saveDb();
      res.json({ ok: true, application: appItem });
      return;
    }
    if (action === "approve") {
      appItem.status = "approved";
      const email = String(appItem.email || "").toLowerCase();
      let existing = db.users.find((u) => String(u.email || "").toLowerCase() === email);
      const generatedPassword = `WLS@${crypto.randomBytes(4).toString("hex")}`;
      if (!existing) {
        existing = {
          id: uid("mem"),
          username: slugify(appItem.name || "member") || uid("u"),
          name: appItem.name,
          email,
          phone: appItem.phone || "",
          photo: appItem.photo || "",
          skills: String(appItem.skills || "")
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean),
          experience: appItem.experience || "",
          portfolio: appItem.portfolio || "",
          social: {
            github: appItem.github || "",
            linkedin: appItem.linkedin || "",
            facebook: appItem.facebook || "",
          },
          position: appItem.position || "Team Member",
          department: appItem.department || "Engineering",
          status: "active",
          role: "member",
          joined: todayIso(),
          showOnSite: true,
          passwordHash: hashPasswordScrypt(generatedPassword),
        };
        db.users.push(existing);
      }
      addAuditLog(req.user!.name, "app_approve", `Approved applicant ${appItem.name}`);
      saveDb();
      res.json({ ok: true, username: existing.username, email: existing.email, password: generatedPassword });
      return;
    }
    res.status(400).json({ ok: false, error: "Unknown action." });
  });

  app.get("/api/notices", requireAuth, (_req, res) => {
    const sorted = [...db.notices].sort((a, b) => Number(Boolean(b.pinned)) - Number(Boolean(a.pinned)));
    res.json(sorted);
  });

  app.post("/api/notices", requireStaff, (req: AuthedRequest, res) => {
    const notice = {
      id: uid("ntc"),
      title: String(req.body?.title || "").trim(),
      body: String(req.body?.body || "").trim(),
      kind: req.body?.kind === "announcement" ? "announcement" : "notice",
      pinned: Boolean(req.body?.pinned),
      date: nowIso(),
      author: req.user!.name,
    };
    if (!notice.title) {
      res.status(400).json({ ok: false, error: "Notice title is required." });
      return;
    }
    db.notices.unshift(notice);
    saveDb();
    res.status(201).json(notice);
  });

  app.put("/api/notices/:id", requireStaff, (req, res) => {
    const n = db.notices.find((x) => x.id === req.params.id);
    if (!n) {
      res.status(404).json({ ok: false, error: "Notice not found." });
      return;
    }
    Object.assign(n, {
      title: req.body?.title ?? n.title,
      body: req.body?.body ?? n.body,
      kind: req.body?.kind ?? n.kind,
      pinned: req.body?.pinned ?? n.pinned,
    });
    saveDb();
    res.json(n);
  });

  app.delete("/api/notices/:id", requireStaff, (req, res) => {
    db.notices = db.notices.filter((x) => x.id !== req.params.id);
    saveDb();
    res.json({ ok: true });
  });

  app.get("/api/contacts", requirePerm("settings", "r"), (_req, res) => {
    res.json(db.contacts);
  });

  app.post("/api/contacts/:id/convert", requirePerm("clients", "c"), (req: AuthedRequest, res) => {
    const contact = db.contacts.find((c) => c.id === req.params.id);
    if (!contact) {
      res.status(404).json({ ok: false, error: "Contact message not found." });
      return;
    }
    const email = String(contact.email || "").toLowerCase();
    let client = db.users.find((u) => String(u.email || "").toLowerCase() === email);
    if (!client) {
      client = {
        id: uid("cli"),
        username: slugify(contact.name || "client") || uid("cli"),
        name: contact.name,
        email,
        phone: "",
        photo: "",
        skills: [],
        experience: "",
        portfolio: "",
        social: {},
        position: "Client",
        department: "Client",
        status: "active",
        role: "client",
        joined: todayIso(),
        showOnSite: false,
      };
      db.users.unshift(client);
    }
    const inviteToken = crypto.randomBytes(20).toString("hex");
    db.invites.push({
      token: inviteToken,
      userId: client.id,
      createdAt: nowIso(),
      expiresAt: new Date(Date.now() + 7 * 86400000).toISOString(),
    });
    addAuditLog(req.user!.name, "contact_convert", `Converted contact ${contact.name} to client`);
    saveDb();
    res.json({ ok: true, clientId: client.id, invite: `/#/invite/${inviteToken}` });
  });

  app.delete("/api/contacts/:id", requirePerm("settings", "r"), (req: AuthedRequest, res) => {
    const before = db.contacts.length;
    db.contacts = db.contacts.filter((c) => c.id !== req.params.id);
    if (db.contacts.length === before) {
      res.status(404).json({ ok: false, error: "Contact message not found." });
      return;
    }
    addAuditLog(req.user!.name, "contact_delete", `Deleted contact message ${req.params.id}`);
    saveDb();
    res.json({ ok: true });
  });

  // =========================================================================
  // CLIENTS, PROJECTS, FILES, COMMENTS, TIMELOGS, TASKS
  // =========================================================================
  app.get("/api/clients", requirePerm("clients", "r"), (_req, res) => {
    res.json(db.users.filter((u) => u.role === "client").map((u) => sanitizeUser(u)));
  });

  app.post("/api/clients", requirePerm("clients", "c"), (req: AuthedRequest, res) => {
    const email = String(req.body?.email || "").trim().toLowerCase();
    const name = String(req.body?.name || "").trim();
    if (!name || !email) {
      res.status(400).json({ ok: false, error: "Name and email are required." });
      return;
    }
    if (db.users.some((u) => String(u.email || "").toLowerCase() === email)) {
      res.status(409).json({ ok: false, error: "Email already exists." });
      return;
    }
    const client: JsonRow = {
      id: uid("cli"),
      username: slugify(name) || uid("cli"),
      name,
      email,
      phone: String(req.body?.phone || ""),
      company: String(req.body?.company || ""),
      address: String(req.body?.address || ""),
      managerId: String(req.body?.managerId || ""),
      photo: "",
      skills: [],
      experience: "",
      portfolio: "",
      social: {},
      position: "Client",
      department: "Client",
      status: "active",
      role: "client",
      joined: todayIso(),
      showOnSite: false,
    };
    db.users.unshift(client);
    const inviteToken = crypto.randomBytes(20).toString("hex");
    db.invites.push({
      token: inviteToken,
      userId: client.id,
      createdAt: nowIso(),
      expiresAt: new Date(Date.now() + 7 * 86400000).toISOString(),
    });
    addAuditLog(req.user!.name, "client_create", `Created client ${name}`);
    saveDb();
    res.status(201).json({ ...sanitizeUser(client), invite: `/#/invite/${inviteToken}` });
  });

  app.put("/api/clients/:id", requirePerm("clients", "u"), (req, res) => {
    const client = db.users.find((u) => u.id === req.params.id && u.role === "client");
    if (!client) {
      res.status(404).json({ ok: false, error: "Client not found." });
      return;
    }
    const patch = { ...(req.body || {}) };
    delete patch.id;
    delete patch.role;
    delete patch.passwordHash;
    Object.assign(client, patch);
    saveDb();
    res.json(sanitizeUser(client));
  });

  app.post("/api/clients/:id/:action", requirePerm("clients", "u"), (req, res) => {
    const client = db.users.find((u) => u.id === req.params.id && u.role === "client");
    if (!client) {
      res.status(404).json({ ok: false, error: "Client not found." });
      return;
    }
    const action = req.params.action;
    if (action === "approve") {
      client.status = "active";
      saveDb();
      res.json({ ok: true, client: sanitizeUser(client) });
      return;
    }
    if (action === "reject") {
      client.status = "blocked";
      saveDb();
      res.json({ ok: true, client: sanitizeUser(client) });
      return;
    }
    if (action === "reset" || action === "invite") {
      const inviteToken = crypto.randomBytes(20).toString("hex");
      db.invites.push({
        token: inviteToken,
        userId: client.id,
        createdAt: nowIso(),
        expiresAt: new Date(Date.now() + 7 * 86400000).toISOString(),
      });
      saveDb();
      res.json({ ok: true, invite: `/#/invite/${inviteToken}` });
      return;
    }
    res.status(400).json({ ok: false, error: "Unsupported action." });
  });

  app.delete("/api/clients/:id", requirePerm("clients", "d"), (req: AuthedRequest, res) => {
    db.users = db.users.filter((u) => !(u.id === req.params.id && u.role === "client"));
    db.sessions = db.sessions.filter((s) => s.userId !== req.params.id);
    addAuditLog(req.user!.name, "client_delete", `Deleted client ${req.params.id}`);
    saveDb();
    res.json({ ok: true });
  });

  app.get("/api/projects", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const rows = me.role === "client" ? db.projects.filter((p) => p.clientId === me.id) : db.projects;
    res.json(rows);
  });

  app.post("/api/projects", requirePerm("projects", "c"), (req: AuthedRequest, res) => {
    const proj: JsonRow = {
      id: uid("prj"),
      title: String(req.body?.title || "").trim(),
      description: String(req.body?.description || ""),
      clientId: String(req.body?.clientId || ""),
      managerId: String(req.body?.managerId || req.user!.id),
      members: Array.isArray(req.body?.members) ? req.body.members : [],
      category: String(req.body?.category || "Web Development"),
      priority: String(req.body?.priority || "medium"),
      budget: Number(req.body?.budget || 0),
      startDate: String(req.body?.startDate || todayIso()),
      deadline: String(req.body?.deadline || ""),
      status: String(req.body?.status || "planning"),
      progress: Number(req.body?.progress || 0),
      archived: false,
      milestones: Array.isArray(req.body?.milestones) ? req.body.milestones : [],
      revisions: [],
    };
    if (!proj.title) {
      res.status(400).json({ ok: false, error: "Project title is required." });
      return;
    }
    db.projects.unshift(proj);
    addAuditLog(req.user!.name, "project_create", `Created project "${proj.title}"`);
    saveDb();
    res.status(201).json(proj);
  });

  app.post("/api/projects/request", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const title = String(req.body?.title || "").trim();
    if (!title) {
      res.status(400).json({ ok: false, error: "Project title is required." });
      return;
    }
    const orderNum = `ORD-${1001 + db.orders.length}`;
    const order: JsonRow = {
      id: uid("ord"),
      number: orderNum,
      userId: me.id,
      userName: me.name,
      userEmail: me.email,
      userRole: me.role,
      title,
      category: String(req.body?.category || "Custom Website"),
      budget: Number(req.body?.budget || 0),
      timeline: String(req.body?.deadline || ""),
      notes: String(req.body?.description || ""),
      status: "pending",
      stage: "Order Received",
      progress: 0,
      messages: [],
      date: nowIso(),
    };
    db.orders.unshift(order);
    notifyUsers(staffIds(), `New project request from ${me.name}: ${title}`);
    saveDb();
    res.status(201).json({ ok: true, order });
  });

  app.put("/api/projects/:id", requirePerm("projects", "u"), (req, res) => {
    const p = db.projects.find((x) => x.id === req.params.id);
    if (!p) {
      res.status(404).json({ ok: false, error: "Project not found." });
      return;
    }
    Object.assign(p, req.body || {}, { id: p.id });
    saveDb();
    res.json(p);
  });

  app.delete("/api/projects/:id", requirePerm("projects", "d"), (req: AuthedRequest, res) => {
    db.projects = db.projects.filter((x) => x.id !== req.params.id);
    addAuditLog(req.user!.name, "project_delete", `Deleted project ${req.params.id}`);
    saveDb();
    res.json({ ok: true });
  });

  app.post("/api/projects/:id/revision", requireAuth, (req: AuthedRequest, res) => {
    const p = db.projects.find((x) => x.id === req.params.id);
    if (!p) {
      res.status(404).json({ ok: false, error: "Project not found." });
      return;
    }
    if (!Array.isArray(p.revisions)) p.revisions = [];
    p.revisions.unshift({
      id: uid("rev"),
      author: req.user!.name,
      text: String(req.body?.text || "").trim(),
      date: nowIso(),
    });
    notifyUsers(staffIds(), `Revision requested on "${p.title}" by ${req.user!.name}`);
    saveDb();
    res.json({ ok: true, project: p });
  });

  app.post("/api/projects/:id/approve", requireAuth, (req: AuthedRequest, res) => {
    const p = db.projects.find((x) => x.id === req.params.id);
    if (!p) {
      res.status(404).json({ ok: false, error: "Project not found." });
      return;
    }
    p.status = "completed";
    p.progress = 100;
    notifyUsers(staffIds(), `Client ${req.user!.name} approved project "${p.title}"`);
    saveDb();
    res.json({ ok: true, project: p });
  });

  app.get("/api/projects/:id/comments", requireAuth, (req, res) => {
    res.json(db.comments.filter((c) => c.projectId === req.params.id));
  });

  app.post("/api/projects/:id/comments", requireAuth, (req: AuthedRequest, res) => {
    const item = {
      id: uid("cmt"),
      projectId: req.params.id,
      authorId: req.user!.id,
      authorName: req.user!.name,
      text: String(req.body?.text || "").trim(),
      date: nowIso(),
    };
    if (!item.text) {
      res.status(400).json({ ok: false, error: "Comment cannot be empty." });
      return;
    }
    db.comments.push(item);
    saveDb();
    res.status(201).json(item);
  });

  app.get("/api/projects/:id/timelogs", requireStaff, (req, res) => {
    res.json(db.timelogs.filter((t) => t.projectId === req.params.id));
  });

  app.post("/api/projects/:id/timelogs", requireStaff, (req: AuthedRequest, res) => {
    const item = {
      id: uid("tl"),
      projectId: req.params.id,
      userId: req.user!.id,
      userName: req.user!.name,
      hours: Number(req.body?.hours || 0),
      note: String(req.body?.note || ""),
      date: String(req.body?.date || todayIso()),
    };
    db.timelogs.unshift(item);
    saveDb();
    res.status(201).json(item);
  });

  app.get("/api/files", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    if (me.role === "client") {
      const myProjIds = new Set(db.projects.filter((p) => p.clientId === me.id).map((p) => p.id));
      res.json(db.files.filter((f) => myProjIds.has(f.projectId) && f.visible !== false));
      return;
    }
    res.json(db.files);
  });

  app.post("/api/projects/:id/files", requireAuth, (req, res) => {
    const item = {
      id: uid("fil"),
      projectId: req.params.id,
      name: String(req.body?.name || "Attachment"),
      url: safeUrl(req.body?.url) || String(req.body?.url || ""),
      type: String(req.body?.type || "document"),
      visible: req.body?.visible !== false,
      date: nowIso(),
    };
    db.files.unshift(item);
    saveDb();
    res.status(201).json(item);
  });

  app.delete("/api/files/:id", requireStaff, (req, res) => {
    db.files = db.files.filter((f) => f.id !== req.params.id);
    saveDb();
    res.json({ ok: true });
  });

  app.get("/api/tasks", requirePerm("tasks", "r"), (_req, res) => {
    res.json(db.tasks);
  });

  app.post("/api/tasks", requirePerm("tasks", "c"), (req, res) => {
    const task = {
      id: uid("tsk"),
      title: String(req.body?.title || "").trim(),
      description: String(req.body?.description || ""),
      assignee: String(req.body?.assignee || ""),
      projectId: String(req.body?.projectId || ""),
      priority: String(req.body?.priority || "medium"),
      deadline: String(req.body?.deadline || ""),
      status: String(req.body?.status || "todo"),
    };
    if (!task.title) {
      res.status(400).json({ ok: false, error: "Task title is required." });
      return;
    }
    db.tasks.unshift(task);
    saveDb();
    res.status(201).json(task);
  });

  app.put("/api/tasks/:id", requirePerm("tasks", "u"), (req, res) => {
    const task = db.tasks.find((t) => t.id === req.params.id);
    if (!task) {
      res.status(404).json({ ok: false, error: "Task not found." });
      return;
    }
    Object.assign(task, req.body || {}, { id: task.id });
    saveDb();
    res.json(task);
  });

  app.delete("/api/tasks/:id", requirePerm("tasks", "d"), (req, res) => {
    db.tasks = db.tasks.filter((t) => t.id !== req.params.id);
    saveDb();
    res.json({ ok: true });
  });

  // =========================================================================
  // ORDERS (Client & Student Website Orders + Details Modal + Order Chat)
  // =========================================================================
  app.get("/api/orders", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const rows =
      me.role === "client" || me.role === "student"
        ? db.orders.filter((o) => o.userId === me.id)
        : db.orders;
    res.json(rows);
  });

  app.get("/api/orders/:id", requireAuth, (req: AuthedRequest, res) => {
    const order = db.orders.find((o) => o.id === req.params.id);
    if (!order) {
      res.status(404).json({ ok: false, error: "Order not found." });
      return;
    }
    const me = req.user!;
    if ((me.role === "client" || me.role === "student") && order.userId !== me.id) {
      res.status(403).json({ ok: false, error: "Access denied." });
      return;
    }
    res.json(order);
  });

  app.post("/api/orders", requireAuth, validateBody(orderCreateSchema), (req: AuthedRequest, res) => {
    const me = req.user!;
    const number = `ORD-${1001 + db.orders.length}`;
    const order: JsonRow = {
      ...req.body,
      id: uid("ord"),
      number,
      userId: me.id,
      userName: me.name,
      userEmail: me.email,
      userPhone: req.body.contactPhone || me.phone || "",
      userRole: me.role,
      budget: Number(req.body.budget || 0),
      status: "pending",
      stage: "Order Received",
      progress: 0,
      extraLinks: [],
      messages: [],
      date: nowIso(),
    };
    db.orders.unshift(order);
    notifyUsers(staffIds(), `New order ${number} from ${me.name}: ${order.title}`);
    addAuditLog(me.name, "order_create", `Placed order ${number}: ${order.title}`);
    saveDb();
    res.status(201).json(order);
  });

  app.put("/api/orders/:id", requireStaff, (req: AuthedRequest, res) => {
    const order = db.orders.find((o) => o.id === req.params.id);
    if (!order) {
      res.status(404).json({ ok: false, error: "Order not found." });
      return;
    }
    const patch = { ...(req.body || {}) };
    delete patch.id;
    delete patch.userId;
    for (const urlField of ["liveUrl", "previewUrl", "figmaUrl", "adminPanelUrl", "repoUrl"]) {
      if (patch[urlField] !== undefined) {
        const raw = String(patch[urlField] || "").trim();
        patch[urlField] = raw ? safeUrl(/^https?:\/\//i.test(raw) ? raw : `https://${raw}`) : "";
      }
    }
    if (Array.isArray(patch.extraLinks)) {
      patch.extraLinks = patch.extraLinks
        .map((l: any) => ({
          id: String(l.id || uid("lnk")),
          label: String(l.label || "").trim().slice(0, 100),
          url: safeUrl(l.url),
        }))
        .filter((l: any) => l.label && l.url);
    }
    Object.assign(order, patch);
    syncOrderToClientProject(order);
    notifyUsers([String(order.userId)], `Your order ${order.number} (${order.title}) was updated — Status: ${order.status}`);
    addAuditLog(req.user!.name, "order_update", `Updated order ${order.number} (${order.status})`);
    saveDb();
    res.json(order);
  });

  app.post("/api/orders/:id/messages", requireAuth, validateBody(orderMessageSchema), (req: AuthedRequest, res) => {
    const order = db.orders.find((o) => o.id === req.params.id);
    if (!order) {
      res.status(404).json({ ok: false, error: "Order not found." });
      return;
    }
    const me = req.user!;
    const isStaff = me.role !== "client" && me.role !== "student";
    if (!isStaff && order.userId !== me.id) {
      res.status(403).json({ ok: false, error: "Access denied." });
      return;
    }
    const rawLink = String(req.body.linkUrl || "").trim();
    const linkUrl = rawLink ? safeUrl(/^https?:\/\//i.test(rawLink) ? rawLink : `https://${rawLink}`) : "";
    if (rawLink && !linkUrl) {
      res.status(400).json({ ok: false, error: "Please enter a valid http:// or https:// link." });
      return;
    }
    const msg = {
      id: uid("omsg"),
      senderId: me.id,
      senderName: me.name,
      senderRole: me.role,
      text: String(req.body.text || "").trim(),
      linkLabel: String(req.body.linkLabel || "").trim() || (linkUrl ? "Attached Link" : ""),
      linkUrl,
      createdAt: nowIso(),
    };
    if (!Array.isArray(order.messages)) order.messages = [];
    order.messages.push(msg);
    if (isStaff) {
      notifyUsers([String(order.userId)], `New message from ${me.name} on order ${order.number}`);
    } else {
      notifyUsers(staffIds(), `New client message from ${me.name} on order ${order.number}`);
    }
    saveDb();
    res.status(201).json({ ok: true, message: msg, order });
  });

  // =========================================================================
  // FINANCE (Summary, Invoices, Payments, Expenses)
  // =========================================================================
  app.get("/api/finance/summary", requirePerm("finance", "r"), (_req, res) => {
    const income = db.payments
      .filter((p) => p.status === "verified")
      .reduce((s, p) => s + Number(p.amount || 0), 0);
    const expense = db.expenses.reduce((s, e) => s + Number(e.amount || 0), 0);
    const due = db.invoices.reduce(
      (s, i) => s + Math.max(0, Number(i.due ?? (Number(i.amount || 0) - Number(i.paid || 0)))),
      0
    );
    res.json({
      income,
      expense,
      profit: income - expense,
      due,
      monthly: computeMonthlyFinance(),
    });
  });

  app.get("/api/invoices", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    res.json(me.role === "client" ? db.invoices.filter((i) => i.clientId === me.id) : db.invoices);
  });

  app.post("/api/invoices", requirePerm("finance", "c"), (req, res) => {
    const amount = Number(req.body?.amount || 0);
    const inv = {
      id: uid("inv"),
      number: `INV-${1001 + db.invoices.length}`,
      clientId: String(req.body?.clientId || ""),
      projectId: String(req.body?.projectId || ""),
      amount,
      paid: 0,
      due: amount,
      dueDate: String(req.body?.dueDate || todayIso()),
      issued: todayIso(),
      note: String(req.body?.note || ""),
      status: "unpaid",
    };
    db.invoices.unshift(inv);
    if (inv.clientId) notifyUsers([inv.clientId], `New invoice ${inv.number} issued (${amount} BDT)`);
    saveDb();
    res.status(201).json(inv);
  });

  app.delete("/api/invoices/:id", requirePerm("finance", "d"), (req, res) => {
    db.invoices = db.invoices.filter((i) => i.id !== req.params.id);
    saveDb();
    res.json({ ok: true });
  });

  app.get("/api/payments", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    res.json(me.role === "client" ? db.payments.filter((p) => p.clientId === me.id) : db.payments);
  });

  app.post("/api/payments", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const inv = db.invoices.find((i) => i.id === req.body?.invoiceId);
    const isStaff = me.role !== "client" && me.role !== "student";
    const amount = Number(req.body?.amount || 0);
    const pay = {
      id: uid("pay"),
      invoiceId: String(req.body?.invoiceId || ""),
      invoiceNumber: inv?.number || String(req.body?.invoiceNumber || ""),
      clientId: isStaff ? String(req.body?.clientId || inv?.clientId || "") : me.id,
      amount,
      method: String(req.body?.method || "bKash"),
      txn: String(req.body?.txn || ""),
      date: todayIso(),
      status: isStaff ? "verified" : "pending",
    };
    db.payments.unshift(pay);
    if (isStaff && inv) {
      inv.paid = Number(inv.paid || 0) + amount;
      inv.due = Math.max(0, Number(inv.amount || 0) - inv.paid);
      inv.status = inv.due <= 0 ? "paid" : "partial";
    } else if (!isStaff) {
      notifyUsers(staffIds(), `New payment submitted by ${me.name} (${amount} BDT)`);
    }
    saveDb();
    res.status(201).json(pay);
  });

  app.post("/api/payments/:id/:action", requirePerm("finance", "a"), (req, res) => {
    const pay = db.payments.find((p) => p.id === req.params.id);
    if (!pay) {
      res.status(404).json({ ok: false, error: "Payment not found." });
      return;
    }
    if (req.params.action === "verify" || req.params.action === "approve") {
      if (pay.status !== "verified") {
        pay.status = "verified";
        const inv = db.invoices.find((i) => i.id === pay.invoiceId);
        if (inv) {
          inv.paid = Number(inv.paid || 0) + Number(pay.amount || 0);
          inv.due = Math.max(0, Number(inv.amount || 0) - inv.paid);
          inv.status = inv.due <= 0 ? "paid" : "partial";
        }
      }
    } else if (req.params.action === "reject") {
      pay.status = "rejected";
    }
    saveDb();
    res.json({ ok: true, payment: pay });
  });

  app.get("/api/expenses", requirePerm("finance", "r"), (_req, res) => {
    res.json(db.expenses);
  });

  app.post("/api/expenses", requirePerm("finance", "c"), (req, res) => {
    const ex = {
      id: uid("exp"),
      title: String(req.body?.title || "").trim(),
      category: String(req.body?.category || "Operations"),
      amount: Number(req.body?.amount || 0),
      date: String(req.body?.date || todayIso()),
    };
    db.expenses.unshift(ex);
    saveDb();
    res.status(201).json(ex);
  });

  app.delete("/api/expenses/:id", requirePerm("finance", "d"), (req, res) => {
    db.expenses = db.expenses.filter((e) => e.id !== req.params.id);
    saveDb();
    res.json({ ok: true });
  });

  // =========================================================================
  // MESSAGES (Direct Chat — Super Admin excluded from contact list) & TICKETS
  // =========================================================================
  app.get("/api/chat/users", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const list = db.users
      .filter((u) => u.id !== me.id && u.role !== "super_admin" && u.status === "active")
      .map((u) => ({
        id: u.id,
        name: u.name,
        role: u.role,
        position: u.position,
        photo: u.photo || "",
      }));
    res.json(list);
  });

  app.get("/api/dm/:peerId", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const peerId = req.params.peerId;
    const thread = db.messages.filter(
      (m) => (m.from === me.id && m.to === peerId) || (m.from === peerId && m.to === me.id)
    );
    let dirty = false;
    for (const m of thread) {
      if (m.to === me.id && !m.read) {
        m.read = true;
        dirty = true;
      }
    }
    if (dirty) saveDb();
    res.json(thread);
  });

  app.post("/api/dm", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const to = String(req.body?.to || "");
    const text = String(req.body?.text || "").trim();
    if (!to || !text) {
      res.status(400).json({ ok: false, error: "Recipient and message text are required." });
      return;
    }
    const msg = {
      id: uid("dm"),
      from: me.id,
      fromName: me.name,
      to,
      text,
      date: nowIso(),
      read: false,
    };
    db.messages.push(msg);
    notifyUsers([to], `New message from ${me.name}`);
    saveDb();
    res.status(201).json(msg);
  });

  app.get("/api/tickets", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    res.json(me.role === "client" ? db.tickets.filter((t) => t.clientId === me.id) : db.tickets);
  });

  app.post("/api/tickets", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const ticket = {
      id: uid("tkt"),
      subject: String(req.body?.subject || "").trim(),
      category: String(req.body?.category || "General"),
      priority: String(req.body?.priority || "medium"),
      description: String(req.body?.description || "").trim(),
      screenshot: String(req.body?.screenshot || ""),
      status: "open",
      clientId: me.id,
      clientName: me.name,
      created: nowIso(),
      replies: [],
    };
    db.tickets.unshift(ticket);
    notifyUsers(staffIds(), `New support ticket from ${me.name}: ${ticket.subject}`);
    saveDb();
    res.status(201).json(ticket);
  });

  app.put("/api/tickets/:id", requirePerm("tickets", "u"), (req, res) => {
    const t = db.tickets.find((x) => x.id === req.params.id);
    if (!t) {
      res.status(404).json({ ok: false, error: "Ticket not found." });
      return;
    }
    if (req.body?.status) t.status = String(req.body.status);
    saveDb();
    res.json(t);
  });

  app.post("/api/tickets/:id/reply", requireAuth, (req: AuthedRequest, res) => {
    const t = db.tickets.find((x) => x.id === req.params.id);
    if (!t) {
      res.status(404).json({ ok: false, error: "Ticket not found." });
      return;
    }
    if (!Array.isArray(t.replies)) t.replies = [];
    t.replies.push({
      id: uid("rep"),
      author: req.user!.name,
      role: req.user!.role,
      text: String(req.body?.text || "").trim(),
      date: nowIso(),
    });
    saveDb();
    res.json(t);
  });

  // =========================================================================
  // AI ASSISTANT (Server-Side Gemini Proxy)
  // =========================================================================
  app.post("/api/ai/chat", requireAuth, async (req: AuthedRequest, res) => {
    const prompt = String(req.body?.message || req.body?.prompt || "").trim();
    if (!prompt) {
      res.status(400).json({ ok: false, error: "Please enter a question." });
      return;
    }
    const apiKey = (process.env.GEMINI_API_KEY || ENV.GEMINI_API_KEY || "").trim();
    if (!apiKey) {
      res.status(503).json({
        ok: false,
        error: "AI Assistant is not configured yet. Please check GEMINI_API_KEY in Settings > Secrets.",
      });
      return;
    }
    try {
      const ai = new GoogleGenAI({
        apiKey,
        httpOptions: {
          headers: {
            "User-Agent": "aistudio-build",
          },
        },
      });
      const roleCtx =
        req.user!.role === "student"
          ? "You are AI Study Mentor, a friendly and concise coding mentor for Web Learn Shop students. Give clear, practical web development, React, TypeScript, CSS, debugging, and career guidance."
          : "You are AI Project Advisor, a helpful project scoping and website advisor for Web Learn Shop clients.";
      const history = Array.isArray(req.body?.history)
        ? req.body.history
            .slice(-8)
            .map(
              (h: any) =>
                `${h.role === "model" || h.role === "assistant" ? "Assistant" : "User"}: ${String(
                  h.text || h.content || ""
                )}`
            )
            .join("\n")
        : "";
      const response = await ai.models.generateContent({
        model: "gemini-4-hydrogen",
        contents: `${history ? `${history}\n` : ""}User: ${prompt}`,
        config: {
          systemInstruction: roleCtx,
        },
      });
      res.json({ ok: true, reply: response.text || "I could not generate a response right now." });
    } catch (err) {
      console.error("[AI Chat]", (err as Error)?.message || err);
      res.status(502).json({ ok: false, error: "Unexpected server response." });
    }
  });

  // =========================================================================
  // COURSES, BATCHES, VIDEOS, SUBMISSIONS, GRADING, QUIZZES, COURSE GUARD
  // =========================================================================
  app.get("/api/courses", (_req, res) => {
    res.json(db.courses);
  });

  app.get("/api/admin/courses", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const mentorOnly = me.role !== "super_admin" && db.courseMentorOnly[me.role] !== false;
    if (mentorOnly) {
      const filtered = db.courses.filter((c) => {
        const mentors: JsonRow[] = Array.isArray(c.mentors) ? c.mentors : [];
        return mentors.some(
          (m) =>
            m.memberId === me.id ||
            (m.memberEmail && String(m.memberEmail).toLowerCase() === String(me.email || "").toLowerCase())
        );
      });
      res.json(filtered);
      return;
    }
    res.json(db.courses);
  });

  app.post("/api/courses", requirePerm("courses", "c"), (req: AuthedRequest, res) => {
    const course: JsonRow = {
      ...req.body,
      id: uid("crs"),
      lessons: Array.isArray(req.body?.lessons) ? req.body.lessons : [],
      modules: Array.isArray(req.body?.modules) ? req.body.modules : [],
      folders: Array.isArray(req.body?.folders) ? req.body.folders : [],
      mentors: Array.isArray(req.body?.mentors) ? req.body.mentors : [],
      createdAt: nowIso(),
    };
    db.courses.unshift(course);
    addAuditLog(req.user!.name, "course_create", `Created course "${course.title}"`);
    saveDb();
    res.status(201).json(course);
  });

  app.put("/api/courses/:id", requirePerm("courses", "u"), (req, res) => {
    const c = db.courses.find((x) => x.id === req.params.id);
    if (!c) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    const patch = { ...(req.body || {}) };
    delete patch.actionPassword;
    Object.assign(c, patch, { id: c.id });
    saveDb();
    res.json({ ok: true, course: c });
  });

  app.delete("/api/courses/:id", requirePerm("courses", "d"), (req: AuthedRequest, res) => {
    if (isCourseGuardConfigured() && !verifyCourseGuardPassword(String(req.body?.actionPassword || ""))) {
      res.status(403).json({ ok: false, error: "Invalid course protection password." });
      return;
    }
    db.courses = db.courses.filter((x) => x.id !== req.params.id);
    addAuditLog(req.user!.name, "course_delete", `Deleted course ${req.params.id}`);
    saveDb();
    res.json({ ok: true });
  });

  app.get("/api/admin/course-guard/status", requireStaff, (_req, res) => {
    res.json({ configured: isCourseGuardConfigured(), viaEnv: Boolean(ENV.COURSE_ACTION_PASSCODE) });
  });

  app.post("/api/admin/course-guard/setup", requireStaff, (req, res) => {
    const pw = String(req.body?.password || "").trim();
    if (pw.length < 4) {
      res.status(400).json({ ok: false, error: "Protection password must be at least 4 characters." });
      return;
    }
    db.courseActionPasscodeHash = hashPasswordScrypt(pw);
    saveDb();
    res.json({ ok: true });
  });

  app.post("/api/admin/course-guard/verify", requireStaff, (req, res) => {
    if (!verifyCourseGuardPassword(String(req.body?.password || ""))) {
      res.status(403).json({ ok: false, error: "Incorrect course protection password." });
      return;
    }
    res.json({ ok: true });
  });

  app.post("/api/admin/course-guard/change", requireStaff, (req, res) => {
    if (ENV.COURSE_ACTION_PASSCODE) {
      res.status(400).json({ ok: false, error: "Managed via COURSE_ACTION_PASSCODE environment variable." });
      return;
    }
    if (db.courseActionPasscodeHash && !verifyCourseGuardPassword(String(req.body?.currentPassword || ""))) {
      res.status(403).json({ ok: false, error: "Current password is incorrect." });
      return;
    }
    const nextPw = String(req.body?.newPassword || "").trim();
    if (nextPw.length < 4) {
      res.status(400).json({ ok: false, error: "New password must be at least 4 characters." });
      return;
    }
    db.courseActionPasscodeHash = hashPasswordScrypt(nextPw);
    saveDb();
    res.json({ ok: true });
  });

  app.put("/api/admin/courses/:id/mentors", requirePerm("courses", "u"), (req, res) => {
    const c = db.courses.find((x) => x.id === req.params.id);
    if (!c) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    if (Array.isArray(req.body?.mentors)) c.mentors = req.body.mentors;
    if (req.body?.mentorsCustomized !== undefined) c.mentorsCustomized = Boolean(req.body.mentorsCustomized);
    if (req.body?.instructor !== undefined) c.instructor = String(req.body.instructor);
    if (req.body?.supportMentor !== undefined) c.supportMentor = req.body.supportMentor;
    saveDb();
    res.json({ ok: true, course: c });
  });

  app.put("/api/admin/courses/:id/structure", requirePerm("courses", "u"), (req, res) => {
    const c = db.courses.find((x) => x.id === req.params.id);
    if (!c) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    if (Array.isArray(req.body?.modules)) c.modules = req.body.modules;
    if (Array.isArray(req.body?.folders)) c.folders = req.body.folders;
    if (req.body?.completionLimitDays !== undefined) c.completionLimitDays = Number(req.body.completionLimitDays || 0);
    if (req.body?.completionExtraXp !== undefined) c.completionExtraXp = Number(req.body.completionExtraXp || 0);
    saveDb();
    res.json({ ok: true, course: c });
  });

  app.post("/api/admin/batches/:id/daily-class", requirePerm("courses", "u"), (req, res) => {
    const c = db.courses.find((x) => x.id === req.params.id);
    if (!c) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    if (req.body?.batchName !== undefined) c.batchName = String(req.body.batchName);
    if (req.body?.dailySchedule !== undefined) c.dailySchedule = String(req.body.dailySchedule);
    if (req.body?.dailyTopic !== undefined) c.dailyTopic = String(req.body.dailyTopic);
    if (req.body?.classMeetUrl !== undefined) c.classMeetUrl = String(req.body.classMeetUrl);
    saveDb();
    res.json({ ok: true, course: c });
  });

  app.post("/api/admin/batches/:id/recordings", requirePerm("courses", "u"), (req, res) => {
    const c = db.courses.find((x) => x.id === req.params.id);
    if (!c) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    if (!Array.isArray(c.lessons)) c.lessons = [];
    const lesson = {
      ...req.body,
      id: uid("les"),
      createdAt: nowIso(),
    };
    c.lessons.push(lesson);
    saveDb();
    res.status(201).json({ ok: true, course: c, lesson });
  });

  app.put("/api/admin/courses/:id/videos/:lessonId", requirePerm("courses", "u"), (req, res) => {
    const c = db.courses.find((x) => x.id === req.params.id);
    if (!c) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    const lessons: JsonRow[] = Array.isArray(c.lessons) ? c.lessons : [];
    const target = lessons.find((l) => l.id === req.params.lessonId);
    if (!target) {
      res.status(404).json({ ok: false, error: "Lesson not found." });
      return;
    }
    const patch = { ...(req.body || {}) };
    delete patch.actionPassword;
    Object.assign(target, patch, { id: target.id });
    saveDb();
    res.json({ ok: true, course: c });
  });

  app.delete("/api/admin/courses/:id/videos/:lessonId", requirePerm("courses", "d"), (req, res) => {
    const c = db.courses.find((x) => x.id === req.params.id);
    if (!c) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    c.lessons = (Array.isArray(c.lessons) ? c.lessons : []).filter((l: JsonRow) => l.id !== req.params.lessonId);
    saveDb();
    res.json({ ok: true, course: c });
  });

  // Video upload (Vercel Blob direct client upload + local dev fallback) & signed streaming
  app.get("/api/admin/course-videos/config", requirePerm("courses", "u"), (_req, res) => {
    if (ENV.BLOB_READ_WRITE_TOKEN) {
      res.json({ ok: true, mode: "blob", maxMb: 500 });
      return;
    }
    if (isReadOnlyRuntime()) {
      res.json({
        ok: false,
        mode: "unconfigured",
        error: "BLOB_READ_WRITE_TOKEN is not configured on the backend.",
      });
      return;
    }
    res.json({ ok: true, mode: "local", maxMb: 150 });
  });

  app.post("/api/admin/course-videos/blob-token", requirePerm("courses", "u"), async (req, res) => {
    if (!ENV.BLOB_READ_WRITE_TOKEN) {
      res.json({
        ok: true,
        mode: isReadOnlyRuntime() ? "unconfigured" : "local",
      });
      return;
    }
    try {
      const rawName = String(req.body?.fileName || "video.mp4");
      const safeBase = path
        .basename(rawName)
        .replace(/[^a-zA-Z0-9._-]/g, "_")
        .slice(0, 80) || "video.mp4";
      const pathname = `course-videos/${Date.now()}_${crypto.randomBytes(4).toString("hex")}_${safeBase}`;
      const clientToken = await generateClientTokenFromReadWriteToken({
        pathname,
        token: ENV.BLOB_READ_WRITE_TOKEN,
        allowedContentTypes: [
          "video/mp4",
          "video/webm",
          "video/quicktime",
          "video/x-matroska",
          "video/ogg",
        ],
        maximumSizeInBytes: 500 * 1024 * 1024,
        addRandomSuffix: true,
      });
      res.json({ ok: true, mode: "blob", clientToken, pathname });
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: (err as Error)?.message || "Could not generate video upload token.",
      });
    }
  });

  app.post("/api/admin/course-videos/blob-upload", async (req, res) => {
    if (!ENV.BLOB_READ_WRITE_TOKEN) {
      res.status(503).json({ ok: false, error: "Vercel Blob storage is not configured." });
      return;
    }
    try {
      const jsonResponse = await handleUpload({
        body: req.body as HandleUploadBody,
        request: req,
        token: ENV.BLOB_READ_WRITE_TOKEN,
        onBeforeGenerateToken: async (pathname) => {
          const user = getAuthUser(req);
          if (!user || !userCan(user, "courses", "u")) {
            throw new Error("Authentication or course permission required.");
          }
          if (!String(pathname || "").startsWith("course-videos/")) {
            throw new Error("Invalid video upload path.");
          }
          return {
            allowedContentTypes: [
              "video/mp4",
              "video/webm",
              "video/quicktime",
              "video/x-matroska",
              "video/ogg",
            ],
            maximumSizeInBytes: 500 * 1024 * 1024,
            addRandomSuffix: true,
            tokenPayload: JSON.stringify({ userId: user.id }),
          };
        },
        onUploadCompleted: async () => {
          // Video URL is saved on the lesson when the admin submits the lesson form.
        },
      });
      res.json(jsonResponse);
    } catch (err) {
      const msg = (err as Error)?.message || "Blob upload handshake failed.";
      const code = msg.includes("Authentication") || msg.includes("permission") ? 403 : 400;
      res.status(code).json({ ok: false, error: msg });
    }
  });

  app.post(
    "/api/admin/course-videos/upload",
    requirePerm("courses", "u"),
    express.raw({ type: () => true, limit: "155mb" }),
    (req, res) => {
      if (isReadOnlyRuntime()) {
        res.status(400).json({
          ok: false,
          error: "Direct upload to Vercel Blob is required in production. Configure BLOB_READ_WRITE_TOKEN.",
        });
        return;
      }
      try {
        fs.mkdirSync(VIDEO_UPLOAD_DIR, { recursive: true });
        const orig = String(req.headers["x-file-name"] || "video.mp4");
        const ext = path.extname(orig).replace(/[^a-zA-Z0-9.]/g, "") || ".mp4";
        const fileName = `vid_${Date.now()}_${crypto.randomBytes(4).toString("hex")}${ext}`;
        const buf = Buffer.isBuffer(req.body) ? req.body : Buffer.from([]);
        if (!buf.length) {
          res.status(400).json({ ok: false, error: "Empty video upload." });
          return;
        }
        fs.writeFileSync(path.join(VIDEO_UPLOAD_DIR, fileName), buf);
        res.json({ ok: true, videoUrl: `/api/course-videos/${fileName}` });
      } catch (err) {
        res.status(500).json({ ok: false, error: (err as Error)?.message || "Upload failed." });
      }
    }
  );

  app.get("/api/courses/:courseId/lessons/:lessonId/video-ticket", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const course = db.courses.find((c) => c.id === req.params.courseId);
    const lesson = (course?.lessons || []).find((l: JsonRow) => l.id === req.params.lessonId);
    if (!course || !lesson) {
      res.status(404).json({ ok: false, error: "Lesson not found." });
      return;
    }

    const isStaffUser = me.role !== "student" && me.role !== "client";
    const hasEnrolled = db.studentProgress.some((p) => p.userId === me.id && p.courseId === course.id);
    const hasApprovedPurchase = db.coursePurchases.some(
      (p) => p.userId === me.id && p.courseId === course.id && p.status === "approved"
    );
    const isFreeOpen = Number(course.price || 0) === 0 && !isCourseAdmissionClosed(course);
    if (!isStaffUser && !course.unlocked && !hasEnrolled && !hasApprovedPurchase && !isFreeOpen) {
      res.status(403).json({ ok: false, error: "Please enroll in this course to watch lessons." });
      return;
    }

    const url = String(lesson.videoUrl || "").trim();
    const isBlobVideo = isVercelBlobUrl(url);
    const isLocalVideo = url.startsWith("/api/course-videos/");
    if (!isBlobVideo && !isLocalVideo) {
      res.status(400).json({ ok: false, error: "Not an uploaded course video." });
      return;
    }

    const exp = Date.now() + 2 * 60 * 60 * 1000;
    const sig = signVideoTicket(`${course.id}|${lesson.id}`, exp);
    res.json({
      ok: true,
      url: `/api/course-videos/stream?courseId=${encodeURIComponent(course.id)}&lessonId=${encodeURIComponent(lesson.id)}&exp=${exp}&sig=${sig}`,
    });
  });

  app.get("/api/course-videos/stream", (req, res) => {
    const courseId = String(req.query.courseId || "");
    const lessonId = String(req.query.lessonId || "");
    const exp = Number(req.query.exp || 0);
    const sig = String(req.query.sig || "");
    const authed = getAuthUser(req);
    const validTicket = verifyVideoTicket(`${courseId}|${lessonId}`, exp, sig);
    if (!authed && !validTicket) {
      res.status(403).json({ ok: false, error: "Video access expired or unauthorized." });
      return;
    }

    const course = db.courses.find((c) => c.id === courseId);
    const lesson = (course?.lessons || []).find((l: JsonRow) => l.id === lessonId);
    const url = String(lesson?.videoUrl || "").trim();
    if (!url) {
      res.status(404).json({ ok: false, error: "Video not found." });
      return;
    }

    if (isVercelBlobUrl(url)) {
      res.redirect(302, url);
      return;
    }

    if (!url.startsWith("/api/course-videos/") || isReadOnlyRuntime()) {
      res.status(404).json({ ok: false, error: "Video file not found." });
      return;
    }

    const fileName = path.basename(url);
    const baseDir = path.resolve(VIDEO_UPLOAD_DIR);
    const fullPath = path.resolve(baseDir, fileName);
    if (!fullPath.startsWith(baseDir + path.sep) || !fs.existsSync(fullPath)) {
      res.status(404).json({ ok: false, error: "Video file not found." });
      return;
    }

    const stat = fs.statSync(fullPath);
    const range = req.headers.range;
    const mime = fileName.endsWith(".webm") ? "video/webm" : "video/mp4";
    if (range) {
      const [startStr, endStr] = range.replace(/bytes=/, "").split("-");
      const start = parseInt(startStr, 10);
      const end = endStr ? parseInt(endStr, 10) : stat.size - 1;
      res.writeHead(206, {
        "Content-Range": `bytes ${start}-${end}/${stat.size}`,
        "Accept-Ranges": "bytes",
        "Content-Length": end - start + 1,
        "Content-Type": mime,
      });
      fs.createReadStream(fullPath, { start, end }).pipe(res);
    } else {
      res.writeHead(200, { "Content-Length": stat.size, "Content-Type": mime });
      fs.createReadStream(fullPath).pipe(res);
    }
  });

  app.get("/api/course-videos/:fileName", (req, res) => {
    const fileName = path.basename(String(req.params.fileName || ""));
    const exp = Number(req.query.exp || 0);
    const sig = String(req.query.sig || "");
    const authed = getAuthUser(req);
    const validTicket = verifyVideoTicket(fileName, exp, sig);
    if (!authed && !validTicket) {
      res.status(403).json({ ok: false, error: "Video access expired or unauthorized." });
      return;
    }
    if (isReadOnlyRuntime()) {
      res.status(404).json({ ok: false, error: "Local disk video streaming is unavailable in serverless mode." });
      return;
    }
    const baseDir = path.resolve(VIDEO_UPLOAD_DIR);
    const fullPath = path.resolve(baseDir, fileName);
    if (!fullPath.startsWith(baseDir + path.sep) || !fs.existsSync(fullPath)) {
      res.status(404).json({ ok: false, error: "Video file not found." });
      return;
    }
    const stat = fs.statSync(fullPath);
    const range = req.headers.range;
    const mime = fileName.endsWith(".webm") ? "video/webm" : "video/mp4";
    if (range) {
      const [startStr, endStr] = range.replace(/bytes=/, "").split("-");
      const start = parseInt(startStr, 10);
      const end = endStr ? parseInt(endStr, 10) : stat.size - 1;
      res.writeHead(206, {
        "Content-Range": `bytes ${start}-${end}/${stat.size}`,
        "Accept-Ranges": "bytes",
        "Content-Length": end - start + 1,
        "Content-Type": mime,
      });
      fs.createReadStream(fullPath, { start, end }).pipe(res);
    } else {
      res.writeHead(200, { "Content-Length": stat.size, "Content-Type": mime });
      fs.createReadStream(fullPath).pipe(res);
    }
  });

  // Submissions & Grading (with Full Resubmission & Previous Marked History)
  app.get("/api/admin/courses/:id/submissions", requireStaff, (req, res) => {
    const course = db.courses.find((c) => c.id === req.params.id);
    if (!course) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    const lessons: JsonRow[] = Array.isArray(course.lessons) ? course.lessons : [];
    const out: JsonRow[] = [];

    for (const prog of db.studentProgress) {
      if (prog.courseId !== course.id || !prog.submissions || typeof prog.submissions !== "object") continue;
      const student = db.users.find((u) => u.id === prog.userId);
      for (const [lessonId, sub] of Object.entries(prog.submissions as Record<string, JsonRow>)) {
        if (!sub || typeof sub !== "object") continue;
        const lesson = lessons.find((l) => l.id === lessonId);
        const inputFields: JsonRow[] = Array.isArray(lesson?.inputFields) ? lesson.inputFields : [];
        const tiers: JsonRow[] = Array.isArray(lesson?.rewardTiers) ? lesson.rewardTiers : [];
        const maxTierMark = tiers.reduce((m, t) => Math.max(m, Number(t.amount || 0)), 0);
        const maxMark = Number(sub.maxMark || maxTierMark || lesson?.maxMark || 60);

        out.push({
          id: `${prog.userId}_${lessonId}`,
          studentId: prog.userId,
          studentName: student?.name || "Student",
          studentEmail: student?.email || "",
          studentPhone: student?.phone || "",
          studentPhoto: student?.photo || "",
          studentUsername: student?.username || "",
          studentDepartment: student?.department || "",
          studentJoined: student?.joined || "",
          studentStatus: student?.status || "active",
          lessonId,
          lessonTitle: lesson?.title || sub.lessonTitle || "Assignment",
          inputFields,
          answers: sub.answers || {},
          submittedAt: sub.submittedAt || "",
          submittedDate: sub.submittedDate || "",
          resubmittedAt: sub.resubmittedAt || "",
          resubmittedDate: sub.resubmittedDate || "",
          submitCount: Number(sub.submitCount || 1),
          history: Array.isArray(sub.history) ? sub.history : [],
          earnedAmount: Number(sub.earnedAmount || 0),
          rewardName: sub.rewardName || lesson?.rewardName || "Mark",
          maxMark,
          marked: Boolean(sub.marked),
          awardedMark: sub.awardedMark !== undefined ? sub.awardedMark : null,
          examinerFeedback: sub.examinerFeedback || "",
          markedAt: sub.markedAt || "",
          markedBy: sub.markedBy || "",
          noReward: Boolean(sub.noReward),
          tierStart: sub.tierStart || "",
          tierEnd: sub.tierEnd || "",
        });
      }
    }

    out.sort((a, b) => String(b.resubmittedAt || b.submittedAt || "").localeCompare(String(a.resubmittedAt || a.submittedAt || "")));
    res.json(out);
  });

  app.post(
    "/api/admin/courses/:id/submissions/grade",
    requireStaff,
    validateBody(gradeSubmissionSchema),
    (req: AuthedRequest, res) => {
      const courseId = req.params.id;
      const { studentId, lessonId, mark, maxMark, feedback } = req.body;
      const prog = db.studentProgress.find((p) => p.userId === studentId && p.courseId === courseId);
      if (!prog || !prog.submissions?.[lessonId]) {
        res.status(404).json({ ok: false, error: "Submission not found." });
        return;
      }
      const sub = prog.submissions[lessonId];
      const prevMark = sub.marked ? Number(sub.awardedMark || 0) : Number(sub.earnedAmount || 0);
      const numericMark = Number(mark);
      const numericMax = Number(maxMark || sub.maxMark || 60);
      if (numericMark > numericMax) {
        res.status(400).json({ ok: false, error: `Mark (${numericMark}) cannot exceed max mark (${numericMax}).` });
        return;
      }

      sub.marked = true;
      sub.awardedMark = numericMark;
      sub.maxMark = numericMax;
      sub.examinerFeedback = String(feedback || "").trim();
      sub.markedAt = nowIso();
      sub.markedBy = req.user!.name;

      // Update latest history entry with grade too
      if (Array.isArray(sub.history) && sub.history.length > 0) {
        const last = sub.history[sub.history.length - 1];
        last.marked = true;
        last.awardedMark = numericMark;
        last.maxMark = numericMax;
        last.examinerFeedback = sub.examinerFeedback;
        last.markedAt = sub.markedAt;
        last.markedBy = sub.markedBy;
      }

      prog.xp = Math.max(0, Number(prog.xp || 0) + (numericMark - prevMark));
      prog.updatedAt = nowIso();
      notifyUsers(
        [studentId],
        `Your assignment was graded: ${numericMark}/${numericMax} ${sub.rewardName || "Mark"}${sub.examinerFeedback ? ` — ${sub.examinerFeedback}` : ""}`
      );
      saveDb();
      res.json({ ok: true, submission: sub });
    }
  );

  app.get("/api/admin/courses/:id/quiz-results", requireStaff, (req, res) => {
    const course = db.courses.find((c) => c.id === req.params.id);
    if (!course) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    const lessons: JsonRow[] = Array.isArray(course.lessons) ? course.lessons : [];
    const quizLessons = lessons.filter((l) => l.itemType === "quiz" || (Array.isArray(l.quizQuestions) && l.quizQuestions.length > 0));
    const quizzes = quizLessons.map((ql) => {
      const attempts: JsonRow[] = [];
      for (const prog of db.studentProgress) {
        if (prog.courseId !== course.id) continue;
        const att = prog.quizAttempts?.[ql.id];
        if (!att) continue;
        const st = db.users.find((u) => u.id === prog.userId);
        attempts.push({
          ...att,
          studentId: prog.userId,
          studentName: st?.name || "Student",
          studentEmail: st?.email || "",
        });
      }
      return { lessonId: ql.id, title: ql.title, totalQuestions: (ql.quizQuestions || []).length, attempts };
    });
    res.json({ ok: true, quizzes });
  });

  // =========================================================================
  // ADMIN: STUDENTS, COURSE PURCHASES, LEADERBOARD, PUBLIC PROFILES
  // =========================================================================
  app.get("/api/admin/course-purchases", requireStaff, (_req, res) => {
    res.json(db.coursePurchases);
  });

  app.post("/api/admin/course-purchases/:id/status", requireStaff, (req: AuthedRequest, res) => {
    const purchase = db.coursePurchases.find((p) => p.id === req.params.id);
    if (!purchase) {
      res.status(404).json({ ok: false, error: "Course purchase request not found." });
      return;
    }
    const nextStatus = req.body?.status === "approved" ? "approved" : "rejected";
    purchase.status = nextStatus;
    purchase.reviewedAt = nowIso();
    purchase.reviewedBy = req.user!.name;

    if (nextStatus === "approved") {
      let prog = db.studentProgress.find((p) => p.userId === purchase.userId && p.courseId === purchase.courseId);
      if (!prog) {
        prog = {
          id: uid("prg"),
          userId: purchase.userId,
          courseId: purchase.courseId,
          completedLessons: [],
          submissions: {},
          quizAttempts: {},
          xp: 50,
          enrolledAt: nowIso(),
          updatedAt: nowIso(),
        };
        db.studentProgress.push(prog);
      }
      notifyUsers([String(purchase.userId)], `Your course "${purchase.courseTitle}" has been unlocked!`);
    } else {
      notifyUsers([String(purchase.userId)], `Your course order for "${purchase.courseTitle}" was rejected.`);
    }
    saveDb();
    res.json({ ok: true, purchase });
  });

  app.get("/api/admin/leaderboard", requireStaff, (_req, res) => {
    res.json(buildLeaderboard());
  });

  app.get("/api/admin/students", requireStaff, (_req, res) => {
    const lb = buildLeaderboard();
    const students = db.users
      .filter((u) => u.role === "student")
      .map((u) => {
        const progs = db.studentProgress.filter((p) => p.userId === u.id);
        const rankRow = lb.find((r) => r.userId === u.id);
        return {
          ...sanitizeUser(u),
          enrolledCount: progs.length,
          totalXp: rankRow?.xp || 0,
          rank: rankRow?.rank || lb.length,
          courseOrdersCount: db.coursePurchases.filter((p) => p.userId === u.id).length,
          ordersCount: db.orders.filter((o) => o.userId === u.id).length,
        };
      });
    res.json(students);
  });

  app.get("/api/admin/students/:id/details", requireStaff, (req, res) => {
    const student = db.users.find((u) => u.id === req.params.id && u.role === "student");
    if (!student) {
      res.status(404).json({ ok: false, error: "Student not found." });
      return;
    }
    const progs = db.studentProgress
      .filter((p) => p.userId === student.id)
      .map((p) => {
        const c = db.courses.find((x) => x.id === p.courseId);
        return {
          courseId: p.courseId,
          courseTitle: c?.title || "Course",
          completedCount: Array.isArray(p.completedLessons) ? p.completedLessons.length : 0,
          totalLessons: Array.isArray(c?.lessons) ? c.lessons.length : 0,
          xp: Number(p.xp || 0),
          updatedAt: p.updatedAt || p.enrolledAt || "",
        };
      });
    res.json({
      user: sanitizeUser(student),
      coursePurchases: db.coursePurchases.filter((p) => p.userId === student.id),
      orders: db.orders.filter((o) => o.userId === student.id),
      progress: progs,
    });
  });

  app.put("/api/admin/students/:id", requireStaff, (req, res) => {
    const student = db.users.find((u) => u.id === req.params.id && u.role === "student");
    if (!student) {
      res.status(404).json({ ok: false, error: "Student not found." });
      return;
    }
    for (const k of ["name", "email", "phone", "whatsapp", "address", "position", "cvUrl", "bio"]) {
      if (req.body?.[k] !== undefined) student[k] = String(req.body[k]);
    }
    saveDb();
    res.json({ ok: true, user: sanitizeUser(student) });
  });

  app.put("/api/admin/students/:id/status", requireStaff, (req, res) => {
    const student = db.users.find((u) => u.id === req.params.id && u.role === "student");
    if (!student) {
      res.status(404).json({ ok: false, error: "Student not found." });
      return;
    }
    student.status = String(req.body?.status || "active");
    student.suspendedReason = student.status === "suspended" ? String(req.body?.reason || "") : "";
    if (student.status !== "active") {
      db.sessions = db.sessions.filter((s) => s.userId !== student.id);
    }
    saveDb();
    res.json({ ok: true, user: sanitizeUser(student) });
  });

  app.put("/api/admin/students/:id/password", requireStaff, (req, res) => {
    const student = db.users.find((u) => u.id === req.params.id && u.role === "student");
    if (!student) {
      res.status(404).json({ ok: false, error: "Student not found." });
      return;
    }
    const pw = String(req.body?.password || "");
    if (pw.length < 8) {
      res.status(400).json({ ok: false, error: "Password must be at least 8 characters." });
      return;
    }
    student.passwordHash = hashPasswordScrypt(pw);
    db.sessions = db.sessions.filter((s) => s.userId !== student.id);
    saveDb();
    res.json({ ok: true });
  });

  app.get("/api/admin/public-profiles", requireStaff, (_req, res) => {
    const list = db.users
      .filter((u) => u.role === "student" && u.publicProfileStatus && u.publicProfileStatus !== "none")
      .map((u) => sanitizeUser(u));
    res.json(list);
  });

  app.post("/api/admin/public-profiles/:id/status", requireStaff, (req: AuthedRequest, res) => {
    const student = db.users.find((u) => u.id === req.params.id && u.role === "student");
    if (!student) {
      res.status(404).json({ ok: false, error: "Student not found." });
      return;
    }
    student.publicProfileStatus = String(req.body?.status || "approved");
    student.publicProfileNote = String(req.body?.note || "");
    student.publicProfileReviewedAt = nowIso();
    student.publicProfileReviewedBy = req.user!.name;
    notifyUsers(
      [String(student.id)],
      `Your public portfolio profile was ${student.publicProfileStatus}${student.publicProfileNote ? `: ${student.publicProfileNote}` : "."}`
    );
    saveDb();
    res.json({ ok: true, user: sanitizeUser(student) });
  });

  // =========================================================================
  // STUDENT PORTAL ENDPOINTS & BATCH SUPPORT
  // =========================================================================
  app.get("/api/student/overview", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const myProgress = db.studentProgress.filter((p) => p.userId === me.id);
    const myPurchases = db.coursePurchases.filter((p) => p.userId === me.id);
    const myOrders = db.orders.filter((o) => o.userId === me.id);
    const lb = buildLeaderboard();
    const visibleLb = lb.filter((r) => !r.hidden || r.userId === me.id);
    const myLb = lb.find((r) => r.userId === me.id);
    const streakLb = [...visibleLb]
      .sort(
        (a, b) =>
          Number(b.currentStreak || 0) - Number(a.currentStreak || 0) ||
          Number(b.longestStreak || 0) - Number(a.longestStreak || 0) ||
          Number(b.xp || 0) - Number(a.xp || 0)
      )
      .map((r, idx) => ({ ...r, streakRank: idx + 1 }));
    const mcqAll = buildMcqLeaderboard().filter((r) => !r.hidden || r.userId === me.id);
    const myMcq = mcqAll.find((r) => r.userId === me.id);
    const mcqByCourse: Record<string, any[]> = {};
    for (const c of db.courses) {
      const cid = String(c.id || "");
      if (!cid) continue;
      mcqByCourse[cid] = buildMcqLeaderboard(cid)
        .filter((r) => !r.hidden || r.userId === me.id)
        .map((r, idx) => ({ ...r, mcqRank: idx + 1 }));
    }
    const myStreak = computeStreak(me.streakCalendar || me.streak?.calendar || {});
    res.json({
      courses: db.courses,
      progress: myProgress,
      purchases: myPurchases,
      orders: myOrders,
      leaderboard: visibleLb,
      mcqLeaderboard: mcqAll,
      mcqByCourse,
      streakLeaderboard: streakLb,
      streak: myStreak,
      stats: {
        enrolledCount: myProgress.length,
        completedLessons: myLb?.completedLessons || 0,
        totalXp: myLb?.xp || 0,
        rank: myLb?.rank || lb.length + 1,
        streak: myStreak,
        currentStreak: myStreak.currentStreak,
        longestStreak: myStreak.longestStreak,
        totalActiveDays: myStreak.totalActiveDays,
        totalMcqCorrect: myMcq?.totalCorrect || 0,
        totalMcqQuestions: myMcq?.totalQuestions || 0,
        mcqQuizzesTaken: myMcq?.quizzesTaken || 0,
        mcqRank: myMcq?.mcqRank || null,
      },
    });
  });

  app.get("/api/student/course-purchases", requireAuth, (req: AuthedRequest, res) => {
    res.json(db.coursePurchases.filter((p) => p.userId === req.user!.id));
  });

  app.post("/api/student/enroll", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const courseId = String(req.body?.courseId || "");
    const course = db.courses.find((c) => c.id === courseId);
    if (!course) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    let prog = db.studentProgress.find((p) => p.userId === me.id && p.courseId === courseId);
    const hasApprovedPurchase = db.coursePurchases.some(
      (p) => p.userId === me.id && p.courseId === courseId && p.status === "approved"
    );
    if (!prog && !hasApprovedPurchase && !course.unlocked) {
      if (isCourseAdmissionClosed(course)) {
        res.status(403).json({
          ok: false,
          error: "Admission last date has passed. Enrollment is now closed for this course.",
        });
        return;
      }
      if (Number(course.price || 0) > 0) {
        res.status(403).json({
          ok: false,
          error: "Please complete payment to enroll in this course.",
        });
        return;
      }
    }
    if (!prog) {
      prog = {
        id: uid("prg"),
        userId: me.id,
        courseId,
        completedLessons: [],
        submissions: {},
        quizAttempts: {},
        xp: 50,
        enrolledAt: nowIso(),
        updatedAt: nowIso(),
      };
      db.studentProgress.push(prog);
      recordStudentActivity(String(me.id));
      saveDb();
    }
    res.json({ ok: true, progress: prog });
  });

  app.post("/api/student/lesson-complete", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const { courseId, lessonId } = req.body || {};
    let prog = db.studentProgress.find((p) => p.userId === me.id && p.courseId === courseId);
    if (!prog) {
      prog = {
        id: uid("prg"),
        userId: me.id,
        courseId,
        completedLessons: [],
        submissions: {},
        quizAttempts: {},
        xp: 0,
        enrolledAt: nowIso(),
        updatedAt: nowIso(),
      };
      db.studentProgress.push(prog);
    }
    if (!Array.isArray(prog.completedLessons)) prog.completedLessons = [];
    if (prog.completedLessons.includes(lessonId)) {
      prog.completedLessons = prog.completedLessons.filter((x: string) => x !== lessonId);
      prog.xp = Math.max(0, Number(prog.xp || 0) - 25);
    } else {
      prog.completedLessons.push(lessonId);
      prog.xp = Number(prog.xp || 0) + 25;
      recordStudentActivity(String(me.id));
    }
    prog.updatedAt = nowIso();
    saveDb();
    res.json({ ok: true, progress: prog });
  });

  app.post("/api/student/streak-ping", requireAuth, (req: AuthedRequest, res) => {
    recordStudentActivity(String(req.user!.id));
    saveDb();
    res.json({ ok: true });
  });

  app.post("/api/student/lesson-submit", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const { courseId, lessonId, answers } = req.body || {};
    const course = db.courses.find((c) => c.id === courseId);
    const lesson = (course?.lessons || []).find((l: JsonRow) => l.id === lessonId);
    if (!course || !lesson) {
      res.status(404).json({ ok: false, error: "Lesson not found." });
      return;
    }
    let prog = db.studentProgress.find((p) => p.userId === me.id && p.courseId === courseId);
    if (!prog) {
      prog = {
        id: uid("prg"),
        userId: me.id,
        courseId,
        completedLessons: [],
        submissions: {},
        quizAttempts: {},
        xp: 0,
        enrolledAt: nowIso(),
        updatedAt: nowIso(),
      };
      db.studentProgress.push(prog);
    }
    if (!prog.submissions || typeof prog.submissions !== "object") prog.submissions = {};
    const existing = prog.submissions[lessonId];
    const now = nowIso();
    const today = todayIso();

    const tiers: JsonRow[] = Array.isArray(lesson.rewardTiers) ? lesson.rewardTiers : [];
    const maxTierMark = tiers.reduce((m, t) => Math.max(m, Number(t.amount || 0)), 0);
    const matchedTier = tiers.find((t) => (!t.startDate || today >= t.startDate) && (!t.endDate || today <= t.endDate));
    const earnedAmount = matchedTier ? Number(matchedTier.amount || 0) : tiers.length > 0 ? 0 : 0;
    const noReward = tiers.length > 0 && !matchedTier;

    const history: JsonRow[] = Array.isArray(existing?.history)
      ? [...existing.history]
      : existing
        ? [
            {
              attempt: 1,
              answers: existing.answers || {},
              submittedAt: existing.submittedAt || "",
              submittedDate: existing.submittedDate || "",
              marked: Boolean(existing.marked),
              awardedMark: existing.awardedMark ?? null,
              maxMark: existing.maxMark || maxTierMark || 60,
              examinerFeedback: existing.examinerFeedback || "",
              markedAt: existing.markedAt || "",
              markedBy: existing.markedBy || "",
            },
          ]
        : [];

    const submitCount = existing ? Number(existing.submitCount || history.length || 1) + 1 : 1;
    const penaltyXp = existing ? Number(lesson.resubmitPenaltyXp || 0) : 0;

    history.push({
      attempt: submitCount,
      answers: answers || {},
      submittedAt: now,
      submittedDate: today,
      marked: false,
      awardedMark: null,
      maxMark: maxTierMark || Number(existing?.maxMark || 60),
      examinerFeedback: "",
      markedAt: "",
      markedBy: "",
    });

    const submission: JsonRow = {
      answers: answers || {},
      submittedAt: existing?.submittedAt || now,
      submittedDate: existing?.submittedDate || today,
      resubmittedAt: existing ? now : "",
      resubmittedDate: existing ? today : "",
      submitCount,
      history,
      earnedAmount,
      rewardName: lesson.rewardName || "Mark",
      maxMark: maxTierMark || Number(existing?.maxMark || 60),
      noReward,
      tierStart: matchedTier?.startDate || "",
      tierEnd: matchedTier?.endDate || "",
      // Resubmission returns to Submissions queue for fresh grading while preserving previous marked history
      marked: false,
      awardedMark: null,
      examinerFeedback: "",
      markedAt: "",
      markedBy: "",
    };

    prog.submissions[lessonId] = submission;
    if (penaltyXp > 0) {
      prog.xp = Math.max(0, Number(prog.xp || 0) - penaltyXp);
    } else if (!existing && earnedAmount > 0) {
      prog.xp = Number(prog.xp || 0) + earnedAmount;
    }
    prog.updatedAt = now;
    recordStudentActivity(String(me.id));
    notifyUsers(staffIds(), `${me.name} ${existing ? "resubmitted" : "submitted"} assignment "${lesson.title}"`);
    saveDb();
    res.json({ ok: true, penaltyXp, submission });
  });

  app.post("/api/student/quiz-submit", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const { courseId, lessonId, answers } = req.body || {};
    const course = db.courses.find((c) => c.id === courseId);
    const lesson = (course?.lessons || []).find((l: JsonRow) => l.id === lessonId);
    if (!course || !lesson) {
      res.status(404).json({ ok: false, error: "Quiz lesson not found." });
      return;
    }
    const questions: JsonRow[] = Array.isArray(lesson.quizQuestions) ? lesson.quizQuestions : [];
    let correctCount = 0;
    for (let i = 0; i < questions.length; i++) {
      const q = questions[i];
      const key = q.id || String(i);
      const ans = answers?.[key] ?? answers?.[String(i)];
      if (Number(ans) === Number(q.correctIndex)) correctCount += 1;
    }
    const totalQuestions = questions.length;
    const scorePct = totalQuestions > 0 ? Math.round((correctCount / totalQuestions) * 100) : 0;

    let prog = db.studentProgress.find((p) => p.userId === me.id && p.courseId === courseId);
    if (!prog) {
      prog = {
        id: uid("prg"),
        userId: me.id,
        courseId,
        completedLessons: [],
        submissions: {},
        quizAttempts: {},
        xp: 0,
        enrolledAt: nowIso(),
        updatedAt: nowIso(),
      };
      db.studentProgress.push(prog);
    }
    if (!prog.quizAttempts || typeof prog.quizAttempts !== "object") prog.quizAttempts = {};
    const attempt = {
      answers: answers || {},
      correctCount,
      totalQuestions,
      scorePct,
      submittedAt: nowIso(),
    };
    const isFirst = !prog.quizAttempts[lessonId];
    prog.quizAttempts[lessonId] = attempt;
    if (isFirst) prog.xp = Number(prog.xp || 0) + correctCount * 10;
    prog.updatedAt = nowIso();
    recordStudentActivity(String(me.id));
    saveDb();
    res.json({ ok: true, attempt });
  });

  app.post("/api/student/buy-course", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const course = db.courses.find((c) => c.id === req.body?.courseId);
    if (!course) {
      res.status(404).json({ ok: false, error: "Course not found." });
      return;
    }
    if (isCourseAdmissionClosed(course)) {
      res.status(403).json({
        ok: false,
        error: "Admission last date has passed. Enrollment is now closed for this course.",
      });
      return;
    }
    const chosenMethod = String(req.body?.paymentMethod || req.body?.method || "bKash").trim();
    if (!["bKash", "Nagad"].includes(chosenMethod)) {
      res.status(400).json({ ok: false, error: "Only bKash or Nagad payment is currently supported." });
      return;
    }
    const txnValue = String(req.body?.transactionId || req.body?.txnId || req.body?.txn || "").trim();
    const feeAmount = Number(course.price || req.body?.amount || 0);
    const purchase = {
      id: uid("cpur"),
      number: `CRS-${String(db.coursePurchases.length + 1).padStart(4, "0")}`,
      userId: me.id,
      userName: me.name,
      userEmail: me.email,
      courseId: course.id,
      courseTitle: course.title,
      price: feeAmount,
      amount: feeAmount,
      method: chosenMethod,
      paymentMethod: chosenMethod,
      senderPhone: String(req.body?.senderPhone || req.body?.phone || "").trim(),
      txnId: txnValue,
      transactionId: txnValue,
      note: String(req.body?.note || "").trim(),
      status: "pending",
      date: nowIso(),
    };
    db.coursePurchases.unshift(purchase);
    notifyUsers(staffIds(), `New course enrollment payment from ${me.name} for "${course.title}"`);
    saveDb();
    res.status(201).json({ ok: true, purchase });
  });

  app.put("/api/student/settings", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    me.studentSettings = { ...(me.studentSettings || {}), ...(req.body || {}) };
    saveDb();
    res.json({ ok: true, user: sanitizeUser(me) });
  });

  app.post("/api/student/public-profile-apply", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    for (const k of ["name", "bio", "phone", "whatsapp", "cvUrl", "photo", "skills", "experiences", "projects", "education", "certificates", "social", "position"]) {
      if (req.body?.[k] !== undefined) me[k] = req.body[k];
    }
    if (!me.profileSlug) me.profileSlug = slugify(me.name || me.username || me.id);
    me.publicProfileStatus = "pending";
    me.publicProfileRequestedAt = nowIso();
    me.publicProfileAppliedAt = nowIso();
    notifyUsers(staffIds(), `Student ${me.name} requested public portfolio approval`);
    saveDb();
    res.json({ ok: true, user: sanitizeUser(me) });
  });

  app.get("/api/batch-support", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const courseId = String(req.query.courseId || "");
    let list = db.batchSupport;
    if (courseId) list = list.filter((t) => t.courseId === courseId);
    if (me.role === "student") list = list.filter((t) => t.userId === me.id);
    res.json(list);
  });

  app.post("/api/batch-support", requireAuth, (req: AuthedRequest, res) => {
    const me = req.user!;
    const ticket = {
      id: uid("bsup"),
      courseId: String(req.body?.courseId || ""),
      userId: me.id,
      userName: me.name,
      userEmail: me.email,
      subject: String(req.body?.subject || "Batch Question").trim(),
      message: String(req.body?.message || "").trim(),
      status: "open",
      date: nowIso(),
      replies: [],
    };
    db.batchSupport.unshift(ticket);
    notifyUsers(staffIds(), `New batch support question from ${me.name}: ${ticket.subject}`);
    saveDb();
    res.status(201).json({ ok: true, ticket });
  });

  app.post("/api/batch-support/:id/reply", requireAuth, (req: AuthedRequest, res) => {
    const ticket = db.batchSupport.find((t) => t.id === req.params.id);
    if (!ticket) {
      res.status(404).json({ ok: false, error: "Support thread not found." });
      return;
    }
    if (!Array.isArray(ticket.replies)) ticket.replies = [];
    ticket.replies.push({
      id: uid("brep"),
      author: req.user!.name,
      role: req.user!.role,
      text: String(req.body?.text || req.body?.reply || "").trim(),
      date: nowIso(),
    });
    if (req.user!.role !== "student") ticket.status = "answered";
    saveDb();
    res.json({ ok: true, ticket });
  });

  // Unknown API routes return clean JSON 404
  app.use("/api", (_req, res) => {
    res.status(404).json({ ok: false, error: "API route not found." });
  });

  app.use(globalErrorHandler);
  return app;
}

export async function startServer(options: { apiOnly?: boolean } = {}) {
  await ensureServerlessReady(true);

  const apiOnly = Boolean(options.apiOnly || ENV.IS_VERCEL || process.env.API_ONLY === "true");
  const app = createApp({ apiOnly });
  const isProd = ENV.NODE_ENV === "production";

  if (!apiOnly && !isProd) {
    const frontendAssetsDir = path.resolve(process.cwd(), "frontend/src/assets");
    if (fs.existsSync(frontendAssetsDir)) {
      app.use("/src/assets", express.static(frontendAssetsDir));
    }
    const { createServer: createViteServer } = await import("vite");
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: "spa",
    });
    app.use(vite.middlewares);
  }

  const port = ENV.PORT || 3000;
  app.listen(port, "0.0.0.0", () => {
    console.log(
      `Web Learn Shop ${apiOnly ? "API " : ""}server running on http://0.0.0.0:${port} (${
        isMongoActive() ? "MongoDB" : "Local fallback"
      })`
    );
  });
}
