import cors from "cors";
import "dotenv/config";
import express from "express";
import { GridFSBucket, MongoClient } from "mongodb";
import { createEventsRouter } from "./events.js";

function requiredEnv(name) {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Missing required environment variable: ${name}`);
  }
  return value;
}

const mongoUri = requiredEnv("MONGODB_URI");
const betterAuthUrl = new URL(requiredEnv("BETTER_AUTH_URL"));
if (betterAuthUrl.protocol !== "http:" && betterAuthUrl.protocol !== "https:") {
  throw new Error("BETTER_AUTH_URL must use HTTP or HTTPS.");
}

const port = Number(process.env.PORT ?? 5000);
if (!Number.isInteger(port) || port < 1 || port > 65535) {
  throw new Error("PORT must be a valid TCP port.");
}

const authOrigin = betterAuthUrl.origin;
const client = new MongoClient(mongoUri);
const db = client.db("Comunity-data");
const eventsCollection = db.collection("events");
const thumbnailBucket = new GridFSBucket(db, {
  bucketName: "eventThumbnails",
});
const app = express();

app.use(cors({ origin: authOrigin, credentials: true }));
app.use(express.json({ limit: "1mb" }));

async function authenticate(req, res, next) {
  const cookie = req.get("cookie");
  if (!cookie) {
    return res.status(401).json({ error: "Please log in to continue." });
  }

  let sessionData;
  let authResponse;
  try {
    authResponse = await fetch(
      new URL("/api/auth/get-session", betterAuthUrl),
      {
        headers: { cookie, accept: "application/json" },
        cache: "no-store",
        redirect: "error",
        signal: AbortSignal.timeout(5000),
      },
    );

    if (authResponse.status === 401) {
      return res.status(401).json({ error: "Please log in to continue." });
    }
    if (!authResponse.ok) {
      throw new Error(`Better Auth returned HTTP ${authResponse.status}.`);
    }

    sessionData = await authResponse.json();
  } catch (error) {
    console.error("Unable to verify the Better Auth session.", error);
    return res
      .status(502)
      .json({ error: "Unable to verify your login session." });
  }

  if (typeof authResponse.headers.getSetCookie === "function") {
    for (const setCookie of authResponse.headers.getSetCookie()) {
      res.append("Set-Cookie", setCookie);
    }
  }

  const user =
    typeof sessionData === "object" &&
    sessionData !== null &&
    "user" in sessionData &&
    typeof sessionData.user === "object" &&
    sessionData.user !== null &&
    "id" in sessionData.user &&
    typeof sessionData.user.id === "string"
      ? sessionData.user
      : null;

  if (!user) {
    return res.status(401).json({ error: "Please log in to continue." });
  }

  req.user = {
    id: user.id,
    email: "email" in user && typeof user.email === "string" ? user.email : "",
  };
  return next();
}

function verifyOrigin(req, res, next) {
  const origin = req.get("origin");
  if (origin && origin !== authOrigin) {
    return res.status(403).json({ error: "Invalid request origin." });
  }
  return next();
}

app.get("/", (_req, res) => {
  res.json({ message: "Hello, World!" });
});

app.use(
  "/api/events",
  createEventsRouter({
    eventsCollection,
    thumbnailBucket,
    authenticate,
    verifyOrigin,
  }),
);

app.use((error, _req, res, _next) => {
  console.error("Unhandled server error.", error);
  if (res.headersSent) return;
  return res.status(500).json({ error: "An unexpected server error occurred." });
});

async function startServer() {
  await client.connect();
  await eventsCollection.createIndexes([
    { key: { eventDate: 1 }, name: "event_date" },
    {
      key: { createdByUserId: 1, eventDate: 1 },
      name: "event_owner_date",
    },
    {
      key: { joinedUserIds: 1, eventDate: 1 },
      name: "event_joined_date",
    },
  ]);
  console.log("Connected to MongoDB.");
  app.listen(port, () => {
    console.log(`Server is running on port ${port}.`);
  });
}

startServer().catch(async (error) => {
  console.error("Unable to start the server.", error);
  await client.close().catch((closeError) => {
    console.error("Unable to close the MongoDB connection.", closeError);
  });
  process.exitCode = 1;
});
