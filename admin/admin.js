// admin.js
// Fastify + MongoDB + Kafka (consumer + producer) + RS256 JWT
import fs from "fs";
import Fastify from "fastify";
import cors from "@fastify/cors";
import jwt from "@fastify/jwt";
import { Kafka, logLevel as KafkaLogLevel } from "kafkajs";
import { MongoClient, ObjectId } from "mongodb";
import { v4 as uuidv4 } from "uuid";

// ---------------- env ----------------
const PORT = parseInt(process.env.PORT_ADMIN || "8004", 10);
const LOG_LEVEL = process.env.LOG_LEVEL || "info";
const MONGO_URI = process.env.MONGO_URI || "mongodb://localhost:27017/app";
const CORS_ALLOWED_ORIGINS = (process.env.CORS_ALLOWED_ORIGINS || "")
  .split(",")
  .map(s => s.trim())
  .filter(Boolean);

const JWT_ISSUER = process.env.JWT_ISSUER || "app.local";
const JWT_AUDIENCE = process.env.JWT_AUDIENCE || "app.clients";
const JWT_PUBLIC_KEY_PATH =
  process.env.JWT_PUBLIC_KEY_PATH || "./secrets/jwt_rs256_public.pem";
const JWT_PUBLIC_KEY = fs.readFileSync(JWT_PUBLIC_KEY_PATH, "utf8");

// Kafka env
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || "kafka:9092")
  .split(",")
  .map(s => s.trim())
  .filter(Boolean);
const KAFKA_CLIENT_ID = process.env.KAFKA_CLIENT_ID || "admin-svc";
const KAFKA_GROUP_ID = process.env.KAFKA_GROUP_ID || "admin-svc-v1";
const KAFKA_SSL = (process.env.KAFKA_SSL || "false").toLowerCase() === "true";
const KAFKA_SASL_MECHANISM = process.env.KAFKA_SASL_MECHANISM; // e.g. "scram-sha-512"
const KAFKA_SASL_USERNAME = process.env.KAFKA_SASL_USERNAME;
const KAFKA_SASL_PASSWORD = process.env.KAFKA_SASL_PASSWORD;
const KAFKA_TOPICS = (process.env.KAFKA_TOPICS ||
  "auth.events,auth.audit,todo.events,todo.audit")
  .split(",")
  .map(s => s.trim())
  .filter(Boolean);

const ADMIN_AUDIT_TOPIC = process.env.ADMIN_AUDIT_TOPIC || "admin.audit";

// ---------------- app & plugins ----------------
const app = Fastify({
  logger: { level: LOG_LEVEL }
});

await app.register(cors, {
  origin: CORS_ALLOWED_ORIGINS.length ? CORS_ALLOWED_ORIGINS : true,
  credentials: true
});

await app.register(jwt, {
  secret: { public: JWT_PUBLIC_KEY },
  verify: { algorithms: ["RS256"], issuer: JWT_ISSUER, audience: JWT_AUDIENCE }
});

// Admin-only guard
const adminOnly = async (req, res) => {
  await req.jwtVerify();
  if (req.user?.role !== "admin") {
    return res.code(403).send({ error: "forbidden" });
  }
};

// ---------------- db ----------------
const mongoClient = new MongoClient(MONGO_URI);
await mongoClient.connect();
const db = mongoClient.db(); // derived from URI

const C_USERS = db.collection("users");
const C_TODOS = db.collection("todos");
const C_EVENTS = db.collection("events"); // raw event trail
const C_METRICS = db.collection("admin_metrics_daily");
const C_PROCESSED = db.collection("processed_events"); // idempotency
const C_SESSIONS = db.collection("admin_sessions"); // user+jti

// ---------------- kafka ----------------
const kafka = new Kafka({
  clientId: KAFKA_CLIENT_ID,
  brokers: KAFKA_BROKERS,
  ssl: KAFKA_SSL || !!KAFKA_SASL_USERNAME,
  sasl:
    KAFKA_SASL_USERNAME && KAFKA_SASL_PASSWORD && KAFKA_SASL_MECHANISM
      ? {
          mechanism: KAFKA_SASL_MECHANISM,
          username: KAFKA_SASL_USERNAME,
          password: KAFKA_SASL_PASSWORD
        }
      : undefined,
  // Keep KafkaJS logs quiet unless debugging; app logger will show milestones
  logLevel: KafkaLogLevel.NOTHING,
  // Reduce metadata flapping by allowing a few retries
  retry: { initialRetryTime: 300, retries: 10, factor: 1.8 }
});

const producer = kafka.producer({ allowAutoTopicCreation: true });
const consumer = kafka.consumer({ groupId: KAFKA_GROUP_ID });

// ---- wait for topics + leaders (fixes "This server does not host this topic-partition") ----
async function waitForTopics({ timeoutMs = 60000, pollMs = 1500 } = {}) {
  const admin = kafka.admin();
  await admin.connect();
  const deadline = Date.now() + timeoutMs;

  // Normalize expected topic list (also include audit topic)
  const required = Array.from(
    new Set([...KAFKA_TOPICS, ADMIN_AUDIT_TOPIC].filter(Boolean))
  );

  while (true) {
    const meta = await admin.fetchTopicMetadata({ topics: required });
    // meta.topics will include unknown topics with empty partitions
    const notReady = [];
    for (const t of required) {
      const info = meta.topics.find(x => x.name === t);
      if (!info || !info.partitions || info.partitions.length === 0) {
        notReady.push(`${t}(no partitions)`);
        continue;
      }
      // Ensure each partition has a leader assigned (leader >= 0)
      const unled = info.partitions.filter(p => p.leader === -1);
      if (unled.length) notReady.push(`${t}(leader pending)`);
    }

    if (notReady.length === 0) {
      await admin.disconnect();
      return;
    }
    if (Date.now() > deadline) {
      await admin.disconnect();
      throw new Error(`Timeout waiting for topics/leaders: ${notReady.join(", ")}`);
    }
    await new Promise(r => setTimeout(r, pollMs));
  }
}

// utility: safe JSON parse
function parseMsg(buf) {
  try {
    return JSON.parse(buf.toString("utf8"));
  } catch {
    return null;
  }
}
function dayStr(d) {
  const x = new Date(d);
  return isNaN(x) ? new Date().toISOString().slice(0, 10) : x.toISOString().slice(0, 10);
}

// emit admin.audit
async function emitAdminAudit(type, adminId, payload = {}, traceId) {
  const evt = {
    event_id: uuidv4(),
    event_type: type,
    event_version: 1,
    occurred_at: new Date().toISOString(),
    producer: "admin-service",
    key: adminId || "anonymous",
    data: { admin_id: adminId, ...payload },
    meta: { trace_id: traceId }
  };
  await producer.send({
    topic: ADMIN_AUDIT_TOPIC,
    messages: [{ key: String(adminId || "0"), value: Buffer.from(JSON.stringify(evt)) }]
  });
}

// process consumed event -> idempotent
async function processEvent(topic, e) {
  if (!e || !e.event_id || !e.event_type) return;

  // idempotency
  const dedup = await C_PROCESSED.updateOne(
    { consumer: KAFKA_GROUP_ID, event_id: e.event_id },
    { $setOnInsert: { first_seen: new Date() } },
    { upsert: true }
  );
  if (!dedup.upsertedId) {
    // already processed
    return;
  }

  // append raw trail
  await C_EVENTS.insertOne({
    topic,
    event_id: e.event_id,
    type: e.event_type,
    producer: e.producer,
    key: e.key,
    data: e.data || {},
    occurred_at: e.occurred_at ? new Date(e.occurred_at) : new Date(),
    ts: new Date()
  });

  // metrics updates (minimal but useful)
  const d = dayStr(e.occurred_at);
  const inc = {};
  switch (e.event_type) {
    case "user.registered":
      inc.new_users = 1;
      break;
    case "user.login.failed":
      inc.failed_logins = 1;
      break;
    case "todo.created":
      inc.todos_created = 1;
      break;
    case "todo.completed":
      inc.todos_completed = 1;
      break;
    default:
      inc.other_events = 1;
  }
  await C_METRICS.updateOne(
    { day: d },
    { $setOnInsert: { day: d }, $inc: inc },
    { upsert: true }
  );

  // session sync from auth events
  if (e.event_type === "token.refresh.rotated" && e.data?.user_id) {
    await C_SESSIONS.updateOne(
      { user_id: new ObjectId(e.data.user_id), jti: e.data.new_jti },
      {
        $set: {
          user_id: new ObjectId(e.data.user_id),
          jti: e.data.new_jti,
          exp: e.data.exp ? new Date(e.data.exp) : null,
          created_at: new Date()
        }
      },
      { upsert: true }
    );
  }
  if (e.event_type === "token.revoked" && e.data?.user_id && e.data?.jti) {
    await C_SESSIONS.updateOne(
      { user_id: new ObjectId(e.data.user_id), jti: e.data.jti },
      { $set: { revoked: true, revoked_at: new Date() } },
      { upsert: true }
    );
  }
  if (e.event_type === "tokens.revoked.batch" && e.data?.user_id) {
    await C_SESSIONS.updateMany(
      { user_id: new ObjectId(e.data.user_id), revoked: { $ne: true } },
      { $set: { revoked: true, revoked_at: new Date() } }
    );
  }
}

async function startKafka() {
  // Gate startup on topics + leader availability
  await waitForTopics();

  await producer.connect();
  await consumer.connect();

  for (const t of KAFKA_TOPICS) {
    await consumer.subscribe({ topic: t, fromBeginning: false });
  }
  app.log.info({ brokers: KAFKA_BROKERS, topics: KAFKA_TOPICS }, "kafka connected");

  await consumer.run({
    // A tiny backoff on errors helps avoid tight loops during rebalance windows
    eachMessage: async ({ topic, message }) => {
      try {
        const evt = parseMsg(message.value);
        if (!evt) return;
        await processEvent(topic, evt);
      } catch (err) {
        app.log.warn({ err, topic }, "event process failed");
        // optional: write to events_dlq collection
        try {
          await db.collection("events_dlq").insertOne({
            source_topic: topic,
            value: message.value?.toString("utf8"),
            ts: new Date(),
            err: String(err && err.message)
          });
        } catch (_) {}
      }
    }
  });
}

// ---------------- health ----------------
app.get("/health", async () => ({
  ok: true,
  ts: new Date().toISOString(),
  service: "admin"
}));

app.get("/healthz", async () => ({
  ok: true,
  ts: new Date().toISOString(),
  service: "admin"
}));

// ---------------- utils ----------------
function toObjId(id) {
  try {
    return new ObjectId(id);
  } catch {
    return null;
  }
}
function num(v, d, min, max) {
  const n = Number.parseInt(v ?? d, 10);
  if (Number.isNaN(n)) return d;
  return Math.min(Math.max(n, min), max);
}
function boolMaybe(v) {
  if (v === undefined) return undefined;
  if (v === "true") return true;
  if (v === "false") return false;
  return undefined;
}

// ---------------- summary ----------------
app.get("/api/admin/summary", { preHandler: adminOnly }, async (req) => {
  // audit
  emitAdminAudit("admin.view.summary", req.user?.sub, {}, req.id).catch(() => {});
  const [users, done, pending, last7d] = await Promise.all([
    C_USERS.countDocuments({}),
    C_TODOS.countDocuments({ completed: true }),
    C_TODOS.countDocuments({ completed: false }),
    C_TODOS.aggregate([
      { $match: { created_at: { $gte: new Date(Date.now() - 7 * 86400 * 1000) } } },
      { $group: { _id: { $dateToString: { format: "%Y-%m-%d", date: "$created_at" } }, count: { $sum: 1 } } },
      { $sort: { _id: 1 } }
    ]).toArray()
  ]);
  return { users, todos: { done, pending }, last7d };
});

// ---------------- users list ----------------
app.get("/api/admin/users", { preHandler: adminOnly }, async (req) => {
  emitAdminAudit("admin.view.users_list", req.user?.sub, { q: req.query?.q }, req.id).catch(() => {});
  const page = num(req.query.page, 1, 1, 1e6);
  const size = num(req.query.size, 20, 1, 100);
  const q = (req.query.q || "").trim();

  const filter = q ? { email: { $regex: q, $options: "i" } } : {};
  const cur = C_USERS.find(filter, { projection: { password_hash: 0 } })
    .sort({ created_at: -1 })
    .skip((page - 1) * size)
    .limit(size);

  const [items, total] = await Promise.all([cur.toArray(), C_USERS.countDocuments(filter)]);
  return { page, size, total, items };
});

// ---------------- user detail ----------------
app.get("/api/admin/users/:id", { preHandler: adminOnly }, async (req, res) => {
  emitAdminAudit("admin.view.user_detail", req.user?.sub, { user_id: req.params.id }, req.id).catch(() => {});
  const oid = toObjId(req.params.id);
  if (!oid) return res.code(400).send({ error: "invalid_user_id" });

  const user = await C_USERS.findOne({ _id: oid }, { projection: { password_hash: 0 } });
  if (!user) return res.code(404).send({ error: "not_found" });

  const [done, pending] = await Promise.all([
    C_TODOS.countDocuments({ user_id: oid, completed: true }),
    C_TODOS.countDocuments({ user_id: oid, completed: false })
  ]);

  return { user, todos: { done, pending } };
});

// ---------------- user todos ----------------
app.get("/api/admin/users/:id/todos", { preHandler: adminOnly }, async (req, res) => {
  emitAdminAudit("admin.view.user_todos", req.user?.sub, { user_id: req.params.id, q: req.query }, req.id).catch(() => {});
  const oid = toObjId(req.params.id);
  if (!oid) return res.code(400).send({ error: "invalid_user_id" });

  const done = boolMaybe(req.query.done);
  const label = req.query.label?.trim();
  const from = req.query.from ? new Date(req.query.from) : undefined;
  const to = req.query.to ? new Date(req.query.to) : undefined;
  const page = num(req.query.page, 1, 1, 1e6);
  const size = num(req.query.size, 20, 1, 100);

  const filter = { user_id: oid };
  if (done !== undefined) filter.completed = done;
  if (label) filter.labels = label;
  if (from || to) {
    filter.created_at = {};
    if (from) filter.created_at.$gte = from;
    if (to) filter.created_at.$lte = to;
  }

  const cur = C_TODOS.find(filter)
    .sort({ created_at: -1 })
    .skip((page - 1) * size)
    .limit(size);

  const [items, total] = await Promise.all([cur.toArray(), C_TODOS.countDocuments(filter)]);
  return { page, size, total, items };
});

// ---------------- global todos ----------------
app.get("/api/admin/todos", { preHandler: adminOnly }, async (req) => {
  emitAdminAudit("admin.view.todos", req.user?.sub, { q: req.query }, req.id).catch(() => {});
  const page = num(req.query.page, 1, 1, 1e6);
  const size = num(req.query.size, 20, 1, 100);
  const done = boolMaybe(req.query.done);
  const q = (req.query.q || "").trim();

  const filter = {};
  if (done !== undefined) filter.completed = done;
  if (q) filter.$text = { $search: q };

  const cur = C_TODOS.find(filter)
    .project(q ? { score: { $meta: "textScore" } } : {})
    .sort(q ? { score: { $meta: "textScore" } } : { created_at: -1 })
    .skip((page - 1) * size)
    .limit(size);

  const [items, total] = await Promise.all([cur.toArray(), C_TODOS.countDocuments(filter)]);
  return { page, size, total, items };
});

// ---------------- events feed ----------------
app.get("/api/admin/events", { preHandler: adminOnly }, async (req) => {
  emitAdminAudit("admin.view.events", req.user?.sub, { q: req.query }, req.id).catch(() => {});
  const page = num(req.query.page, 1, 1, 1e6);
  const size = num(req.query.size, 20, 1, 100);
  const type = (req.query.type || "").trim();
  const uid = req.query.user_id ? toObjId(req.query.user_id) : undefined;

  const filter = {};
  if (type) filter.type = type;
  if (uid) filter["data.user_id"] = uid; // best-effort if present

  const cur = C_EVENTS.find(filter)
    .sort({ ts: -1 })
    .skip((page - 1) * size)
    .limit(size);

  const [items, total] = await Promise.all([cur.toArray(), C_EVENTS.countDocuments(filter)]);
  return { page, size, total, items };
});

// ---------------- start/stop ----------------
async function start() {
  try {
    app.log.info("starting admin service");
    await startKafka();
    await app.listen({ port: PORT, host: "0.0.0.0" });
    app.log.info({ port: PORT }, "admin service ready");
  } catch (err) {
    app.log.error({ err }, "startup failed");
    process.exit(1);
  }
}
process.on("SIGINT", async () => {
  app.log.info("SIGINT received, shutting down");
  try {
    await app.close();
    await consumer.disconnect();
    await producer.disconnect();
  } catch (_) {
  } finally {
    await mongoClient.close();
    process.exit(0);
  }
});
process.on("SIGTERM", async () => {
  app.log.info("SIGTERM received, shutting down");
  try {
    await app.close();
    await consumer.disconnect();
    await producer.disconnect();
  } catch (_) {
  } finally {
    await mongoClient.close();
    process.exit(0);
  }
});

start();
