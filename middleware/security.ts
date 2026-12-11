import cors from "cors";
import type { NextFunction, Request, Response } from "express";
import rateLimit from "express-rate-limit";
import helmet from "helmet";
import { ENV } from "../config/env.ts";

export function buildHelmetMiddleware() {
  return helmet({
    contentSecurityPolicy: false, // Allows Vite module scripts & inline theme bootstrapping cleanly
    frameguard: false, // Allows preview inside AI Studio iframe
    crossOriginEmbedderPolicy: false,
    crossOriginResourcePolicy: { policy: "cross-origin" },
    referrerPolicy: { policy: "strict-origin-when-cross-origin" },
    hsts: ENV.NODE_ENV === "production" ? { maxAge: 15552000, includeSubDomains: true } : false,
  });
}

export function buildCorsMiddleware() {
  const allowedOrigins = new Set<string>([
    "https://weblearnshop.vercel.app",
  ]);
  const addOrigin = (raw: string) => {
    const s = raw.trim();
    if (!s) return;
    try {
      allowedOrigins.add(new URL(s).origin);
    } catch {
      // ignore invalid origin strings
    }
  };

  if (ENV.APP_URL) addOrigin(ENV.APP_URL);
  if (ENV.CORS_ORIGIN) {
    for (const part of ENV.CORS_ORIGIN.split(",")) {
      addOrigin(part);
    }
  }

  return cors({
    origin(origin, callback) {
      // Allow same-origin / server-to-server requests with no Origin header
      if (!origin) {
        callback(null, true);
        return;
      }
      if (allowedOrigins.has(origin)) {
        callback(null, true);
        return;
      }
      // Allow localhost dev, AI Studio preview, and Vercel preview/production hostnames
      try {
        const u = new URL(origin);
        if (
          u.hostname === "localhost" ||
          u.hostname === "127.0.0.1" ||
          u.hostname.endsWith(".run.app") ||
          u.hostname.endsWith(".vercel.app")
        ) {
          callback(null, true);
          return;
        }
      } catch {
        // reject malformed origin
      }
      callback(new Error("Origin not allowed by CORS policy"));
    },
    credentials: true,
    methods: ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
    allowedHeaders: ["Content-Type", "Authorization", "X-Requested-With"],
  });
}

function stripMongoOperators(value: unknown, depth = 0): unknown {
  if (depth > 14 || value === null || value === undefined) return value;
  if (Array.isArray(value)) {
    return value.map((item) => stripMongoOperators(item, depth + 1));
  }
  if (typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [key, val] of Object.entries(value as Record<string, unknown>)) {
      if (key.startsWith("$") || key.includes(".") || key === "__proto__" || key === "constructor" || key === "prototype") {
        continue;
      }
      out[key] = stripMongoOperators(val, depth + 1);
    }
    return out;
  }
  return value;
}

export function sanitizeNoSqlInput(req: Request, _res: Response, next: NextFunction) {
  if (req.body && typeof req.body === "object") {
    req.body = stripMongoOperators(req.body);
  }
  if (req.query && typeof req.query === "object") {
    const cleaned = stripMongoOperators(req.query) as Record<string, any>;
    for (const key of Object.keys(req.query)) {
      if (!(key in cleaned)) {
        delete (req.query as Record<string, any>)[key];
      }
    }
  }
  next();
}

export const authRateLimiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  max: 25,
  standardHeaders: true,
  legacyHeaders: false,
  message: { ok: false, error: "Too many login or registration attempts. Please try again in 15 minutes." },
});

export const publicFormRateLimiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  max: 30,
  standardHeaders: true,
  legacyHeaders: false,
  message: { ok: false, error: "Too many submissions from this IP. Please try again shortly." },
});

export const apiRateLimiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  max: 900,
  standardHeaders: true,
  legacyHeaders: false,
  message: { ok: false, error: "Rate limit exceeded. Please slow down and try again." },
});

export function globalErrorHandler(err: unknown, _req: Request, res: Response, _next: NextFunction) {
  const msg = err instanceof Error ? err.message : "Internal server error";
  if (msg.includes("CORS")) {
    res.status(403).json({ ok: false, error: "Origin not permitted." });
    return;
  }
  console.error("[API Error]", msg);
  res.status(500).json({ ok: false, error: "An unexpected server error occurred." });
}
