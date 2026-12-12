# WebLearnShop Backend (Express + MongoDB, Vercel ready)

## Local run
```bash
npm install
cp .env.example .env   # fill in real values
npm run dev            # http://localhost:3000
```

## Deploy to Vercel
1. Push this folder as its own GitHub repo (`.env` must NOT be pushed).
2. Vercel > New Project > import the repo (Framework: Other, Root Directory: `./`).
3. Add every variable from `.env.example` in Environment Variables
   (MONGODB_URI, SUPER_ADMIN_*, COURSE_ACTION_PASSCODE, VIDEO_TICKET_SECRET, BLOB_READ_WRITE_TOKEN, CORS_ORIGIN, APP_URL).
4. Vercel > Storage > create a Blob store and connect it (this sets BLOB_READ_WRITE_TOKEN).
5. Deploy, then open `https://<your-backend>.vercel.app/api/health`.

## After changing code
`api/index.js` is a bundled build of `serverApp.ts`. After editing any backend code run:
```bash
npm run build:api
```
and commit the updated `api/index.js`.

## Migrate old local data (.data/db.json) to MongoDB
```bash
npm run migrate
```
