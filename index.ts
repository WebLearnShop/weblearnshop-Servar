import { startServer } from "./serverApp.ts";

const apiOnly = process.env.API_ONLY === "true";

startServer({ apiOnly }).catch((err) => {
  console.error("Failed to start standalone backend server:", err);
  process.exit(1);
});
