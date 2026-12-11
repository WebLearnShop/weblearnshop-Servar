import type { NextFunction, Request, Response } from "express";
import { z } from "zod";

export const loginSchema = z.object({
  identifier: z.string().trim().min(1, "Email or username is required.").max(140).optional(),
  email: z.string().trim().max(140).optional(),
  username: z.string().trim().max(140).optional(),
  password: z.string().min(1, "Password is required.").max(200),
}).refine(
  (d) => Boolean((d.identifier || d.email || d.username || "").trim()),
  { message: "Email or username is required." }
);

export const registerSchema = z.object({
  name: z.string().trim().min(2, "Full name must be at least 2 characters.").max(100),
  email: z.string().trim().email("Please enter a valid email address.").max(140),
  password: z.string().min(8, "Password must be at least 8 characters.").max(200),
  confirm: z.string().max(200).optional(),
  accountType: z.enum(["client", "student"]).optional(),
  role: z.enum(["client", "student"]).optional(),
  phone: z.string().trim().max(50).optional(),
  company: z.string().trim().max(120).optional(),
  department: z.string().trim().max(100).optional(),
});

export const contactSchema = z.object({
  name: z.string().trim().min(1, "Name is required.").max(100),
  email: z.string().trim().email("Valid email is required.").max(140),
  message: z.string().trim().min(2, "Please write a message.").max(3000),
});

export const orderCreateSchema = z.object({
  title: z.string().trim().min(1, "Order title / project name is required.").max(160),
  category: z.string().trim().max(80).optional(),
  budget: z.union([z.number(), z.string()]).optional(),
  timeline: z.string().trim().max(80).optional(),
  notes: z.string().trim().max(4000).optional(),
}).passthrough();

export const orderMessageSchema = z.object({
  text: z.string().trim().max(3000).optional(),
  linkLabel: z.string().trim().max(100).optional(),
  linkUrl: z.string().trim().max(600).optional(),
}).refine(
  (d) => Boolean((d.text || "").trim() || (d.linkUrl || "").trim()),
  { message: "Please write a message or attach a valid link." }
);

export const gradeSubmissionSchema = z.object({
  studentId: z.string().trim().min(1, "Student ID is required.").max(80),
  lessonId: z.string().trim().min(1, "Assignment ID is required.").max(80),
  mark: z.coerce.number().min(0, "Mark must be 0 or higher.").max(100000),
  maxMark: z.coerce.number().positive().max(100000).optional(),
  feedback: z.string().trim().max(2000).optional(),
});

export function validateBody<T extends z.ZodTypeAny>(schema: T) {
  return (req: Request, res: Response, next: NextFunction) => {
    const parsed = schema.safeParse(req.body ?? {});
    if (!parsed.success) {
      const firstIssue = parsed.error.issues[0]?.message || "Invalid request payload.";
      res.status(400).json({ ok: false, error: firstIssue });
      return;
    }
    req.body = parsed.data;
    next();
  };
}
