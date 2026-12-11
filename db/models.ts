import mongoose, { Model, Schema } from "mongoose";

export type JsonRow = Record<string, any>;

const recordSchema = new Schema(
  {
    _docId: { type: String, required: true, unique: true, index: true },
    data: { type: Schema.Types.Mixed, required: true },
    updatedAt: { type: Date, default: Date.now },
  },
  {
    minimize: false,
    versionKey: false,
    strict: true,
  }
);

const singletonSchema = new Schema(
  {
    key: { type: String, required: true, unique: true, index: true },
    data: { type: Schema.Types.Mixed, required: true },
    updatedAt: { type: Date, default: Date.now },
  },
  {
    minimize: false,
    versionKey: false,
    strict: true,
  }
);

export interface RecordDoc {
  _docId: string;
  data: JsonRow;
  updatedAt: Date;
}

export interface SingletonDoc {
  key: string;
  data: JsonRow;
  updatedAt: Date;
}

function getCollectionModel(modelName: string, collectionName: string): Model<RecordDoc> {
  if (mongoose.models[modelName]) {
    return mongoose.models[modelName] as Model<RecordDoc>;
  }
  return mongoose.model<RecordDoc>(modelName, recordSchema as Schema<RecordDoc>, collectionName);
}

export const AppConfigModel: Model<SingletonDoc> =
  (mongoose.models.AppConfig as Model<SingletonDoc>) ||
  mongoose.model<SingletonDoc>("AppConfig", singletonSchema as Schema<SingletonDoc>, "app_configs");

export const COLLECTION_MODELS: Record<string, Model<RecordDoc>> = {
  users: getCollectionModel("UserRecord", "users"),
  applications: getCollectionModel("ApplicationRecord", "applications"),
  contacts: getCollectionModel("ContactRecord", "contacts"),
  notices: getCollectionModel("NoticeRecord", "notices"),
  projects: getCollectionModel("ProjectRecord", "projects"),
  files: getCollectionModel("FileRecord", "files"),
  comments: getCollectionModel("CommentRecord", "comments"),
  timelogs: getCollectionModel("TimeLogRecord", "timelogs"),
  tasks: getCollectionModel("TaskRecord", "tasks"),
  invoices: getCollectionModel("InvoiceRecord", "invoices"),
  payments: getCollectionModel("PaymentRecord", "payments"),
  expenses: getCollectionModel("ExpenseRecord", "expenses"),
  tickets: getCollectionModel("TicketRecord", "tickets"),
  messages: getCollectionModel("MessageRecord", "messages"),
  notifications: getCollectionModel("NotificationRecord", "notifications"),
  logs: getCollectionModel("AuditLogRecord", "audit_logs"),
  sessions: getCollectionModel("SessionRecord", "sessions"),
  invites: getCollectionModel("InviteRecord", "invites"),
  courses: getCollectionModel("CourseRecord", "courses"),
  courseFolders: getCollectionModel("CourseFolderRecord", "course_folders"),
  studentProgress: getCollectionModel("StudentProgressRecord", "student_progress"),
  coursePurchases: getCollectionModel("CoursePurchaseRecord", "course_purchases"),
  batchSupport: getCollectionModel("BatchSupportRecord", "batch_support"),
  orders: getCollectionModel("OrderRecord", "orders"),
};

export const SINGLETON_KEYS = [
  "meta",
  "settings",
  "content",
  "perms",
  "courseMentorOnly",
] as const;
