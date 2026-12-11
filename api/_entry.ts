// Vercel serverless entry (source). `npm run build` bundles this into api/index.js.
import { createApp } from "../serverApp.ts";

const app = createApp({ apiOnly: true });

export default app;
