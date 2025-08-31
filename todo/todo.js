import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import Fastify from 'fastify';
import jwt from '@fastify/jwt';
import cors from '@fastify/cors';
import { MongoClient, ObjectId } from 'mongodb';
import { Kafka, logLevel as KLog } from 'kafkajs';

// ----------------- env -----------------
const __filename = fileURLToPath(import.meta.url);
const __dirname  = path.dirname(__filename);

const PORT               = Number.parseInt(process.env.PORT_TODO || '8002', 10);
const MONGO_URI          = process.env.MONGO_URI || 'mongodb://localhost:27017/app';
const JWT_PUBLIC_KEY_PATH= process.env.JWT_PUBLIC_KEY_PATH || '/secrets/jwt_rs256_public.pem';
const JWT_ISSUER         = process.env.JWT_ISSUER || 'app.local';
const JWT_AUDIENCE       = process.env.JWT_AUDIENCE || 'app.clients';
const LOG_LEVEL          = process.env.LOG_LEVEL || 'info';
const SERVICE_VERSION    = process.env.SERVICE_VERSION || '1.0.0';
const CORS_ORIGINS       = (process.env.CORS_ALLOWED_ORIGINS || 'http://localhost:5173')
  .split(',').map(s => s.trim()).filter(Boolean);

// Kafka config (optional)
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || '').split(',').map(s => s.trim()).filter(Boolean);
const KAFKA_CLIENT_ID = process.env.KAFKA_CLIENT_ID || 'todo-service';
const KAFKA_TOPIC_TODO_EVENTS = process.env.KAFKA_TOPIC_TODO_EVENTS || 'todo.events';
const KAFKA_TOPIC_TODO_AUDIT  = process.env.KAFKA_TOPIC_TODO_AUDIT  || 'todo.audit';
const KAFKA_TOPIC_TODO_LIFECYCLE = process.env.KAFKA_TOPIC_TODO_LIFECYCLE || 'todo.lifecycle';
const TODO_PUBLISH_LIFECYCLE = /^true$/i.test(process.env.TODO_PUBLISH_LIFECYCLE || 'false');

// SASL/S SL (prod)
const KAFKA_SASL_MECHANISM = process.env.KAFKA_SASL_MECHANISM || '';  // SCRAM-SHA-512 | PLAIN
const KAFKA_SASL_USERNAME  = process.env.KAFKA_SASL_USERNAME  || '';
const KAFKA_SASL_PASSWORD  = process.env.KAFKA_SASL_PASSWORD  || '';
const KAFKA_SSL            = /^true$/i.test(process.env.KAFKA_SSL || 'false'); // set true for TLS

// derive dbName deterministically from MONGO_URI path, fallback "app"
function dbNameFromUri(uri) {
  try {
    const withoutQuery = uri.split('?')[0];
    const parts = withoutQuery.split('/');
    const name = parts[parts.length - 1] || '';
    return name || 'app';
  } catch {
    return 'app';
  }
}

// ----------------- fastify -----------------
const fastify = Fastify({
  logger: {
    level: LOG_LEVEL,
    transport: { target: 'pino-pretty', options: { translateTime: 'HH:MM:ss Z', ignore: 'pid,hostname' } }
  }
});

// ----------------- JWT public key load -----------------
let publicKey;
try {
  const keyPath = path.isAbsolute(JWT_PUBLIC_KEY_PATH)
    ? JWT_PUBLIC_KEY_PATH
    : path.join(__dirname, JWT_PUBLIC_KEY_PATH);
  publicKey = fs.readFileSync(keyPath, 'utf8');
  fastify.log.info({ JWT_PUBLIC_KEY_PATH: keyPath }, 'JWT public key loaded');
} catch (err) {
  fastify.log.error({ err, JWT_PUBLIC_KEY_PATH }, 'Failed to load JWT public key');
  process.exit(1);
}

// ----------------- db handles -----------------
let mongoClient;
let db;
const DB_NAME = dbNameFromUri(MONGO_URI);

// ----------------- kafka (optional) -----------------
let kafkaProducer = null;

function buildKafka() {
  if (!KAFKA_BROKERS.length) return null;
  const cfg = { clientId: KAFKA_CLIENT_ID, brokers: KAFKA_BROKERS, logLevel: KLog.NOTHING };
  if (KAFKA_SSL) cfg.ssl = true;
  if (KAFKA_SASL_MECHANISM && KAFKA_SASL_USERNAME) {
    cfg.sasl = { mechanism: KAFKA_SASL_MECHANISM.toLowerCase(), username: KAFKA_SASL_USERNAME, password: KAFKA_SASL_PASSWORD };
  }
  return new Kafka(cfg);
}

async function emitEvent(eventType, { key, data, meta = {} }) {
  if (!kafkaProducer) return;
  try {
    const envelope = {
      event_id: cryptoRandomHex(),
      event_type: eventType,
      event_version: 1,
      occurred_at: new Date().toISOString(),
      producer: 'todo-service',
      key,
      data,
      meta
    };
    // main stream keyed by user_id
    await kafkaProducer.send({
      topic: KAFKA_TOPIC_TODO_EVENTS,
      messages: [{ key: Buffer.from(String(key)), value: Buffer.from(JSON.stringify(envelope)) }]
    });
    // optional per-todo lifecycle stream (key = todo_id)
    if (TODO_PUBLISH_LIFECYCLE && data?.todo_id) {
      const env2 = { ...envelope, key: data.todo_id };
      await kafkaProducer.send({
        topic: KAFKA_TOPIC_TODO_LIFECYCLE,
        messages: [{ key: Buffer.from(String(data.todo_id)), value: Buffer.from(JSON.stringify(env2)) }]
      });
    }
  } catch (err) {
    fastify.log.warn({ err }, 'kafka emitEvent failed');
  }
}

async function emitAudit(eventType, { key, data, meta = {} }) {
  if (!kafkaProducer) return;
  try {
    const envelope = {
      event_id: cryptoRandomHex(),
      event_type: eventType,
      event_version: 1,
      occurred_at: new Date().toISOString(),
      producer: 'todo-service',
      key,
      data,
      meta
    };
    await kafkaProducer.send({
      topic: KAFKA_TOPIC_TODO_AUDIT,
      messages: [{ key: Buffer.from(String(key || 'audit')), value: Buffer.from(JSON.stringify(envelope)) }]
    });
  } catch (err) {
    fastify.log.warn({ err }, 'kafka emitAudit failed');
  }
}

function cryptoRandomHex() {
  return [...crypto.getRandomValues(new Uint8Array(16))].map(b => b.toString(16).padStart(2, '0')).join('');
}

// ----------------- schemas -----------------
const checklistItemSchema = {
  type: 'object',
  required: ['text'],
  additionalProperties: false,
  properties: {
    text: { type: 'string', minLength: 1, maxLength: 200 },
    done: { type: 'boolean' }
  }
};

const todoCreateSchema = {
  type: 'object',
  required: ['title'],
  additionalProperties: false,
  properties: {
    title: { type: 'string', minLength: 1, maxLength: 200 },
    description: { type: 'string', maxLength: 4000 },
    due_at: { type: 'string' },
    labels: { type: 'array', maxItems: 10, items: { type: 'string', minLength: 1, maxLength: 30 } },
    priority: { type: 'string', enum: ['low', 'med', 'high'], default: 'med' },
    checklist: { type: 'array', items: checklistItemSchema, default: [] }
  }
};

const todoUpdateSchema = {
  type: 'object',
  additionalProperties: false,
  properties: {
    title: { type: 'string', minLength: 1, maxLength: 200 },
    description: { type: 'string', maxLength: 4000 },
    status: { type: 'string', enum: ['todo', 'in_progress', 'blocked', 'done'] },
    completed: { type: 'boolean' },
    due_at: { type: 'string' },
    labels: { type: 'array', maxItems: 10, items: { type: 'string', minLength: 1, maxLength: 30 } },
    priority: { type: 'string', enum: ['low', 'med', 'high'] }
  }
};

const idParamSchema = {
  type: 'object',
  properties: { id: { type: 'string', pattern: '^[0-9a-fA-F]{24}$' } },
  required: ['id'],
  additionalProperties: false
};

const idItemParamSchema = {
  type: 'object',
  properties: {
    id: { type: 'string', pattern: '^[0-9a-fA-F]{24}$' },
    itemId: { type: 'string', pattern: '^[0-9a-fA-F]{24}$' }
  },
  required: ['id', 'itemId'],
  additionalProperties: false
};

// ----------------- helpers -----------------
const ensureId = id => ObjectId.isValid(id) ? new ObjectId(id) : null;

async function authenticate(request, reply) {
  try {
    await request.jwtVerify();
  } catch {
    // audit
    await emitAudit('todo.auth.failed', { key: request.user?.sub || '', data: { url: request.url } });
    return reply.code(401).send({ error: { code: 'unauthorized', message: 'Invalid or expired token' } });
  }
}

function normalizeDate(s) {
  if (!s) return null;
  const d = new Date(s);
  return Number.isNaN(d.getTime()) ? null : d;
}

function fmtChecklistItem(it) {
  return { id: it.id.toString(), text: it.text, done: !!it.done };
}

function formatTodo(todo) {
  return {
    id: todo._id.toString(),
    title: todo.title,
    description: todo.description ?? null,
    completed: !!todo.completed,
    status: todo.status || 'todo',
    due_at: todo.due_at || null,
    labels: Array.isArray(todo.labels) ? todo.labels : [],
    priority: todo.priority || 'med',
    checklist: (todo.checklist || []).map(fmtChecklistItem),
    created_at: todo.created_at,
    updated_at: todo.updated_at
  };
}

function computeParentCompletedFromChecklist(checklist, fallback) {
  if (!checklist || checklist.length === 0) return fallback;
  return checklist.every(it => !!it.done);
}

async function logEvent(userId, type, metadata = {}) {
  try {
    await db.collection('events').insertOne({
      user_id: new ObjectId(userId),
      type,
      metadata,
      ts: new Date()
    });
  } catch (err) {
    fastify.log.warn({ err }, 'event log failed');
  }
}

function syncStatusCompleted(existing, updates) {
  let completed = typeof updates.completed === 'boolean' ? updates.completed : existing.completed || false;
  let status = updates.status || existing.status || 'todo';
  if (completed) status = 'done';
  if (status === 'done') completed = true;
  return { completed, status };
}

function changedFields(existing, updates) {
  const keys = ['title', 'description', 'due_at', 'labels', 'priority', 'status', 'completed'];
  const out = [];
  for (const k of keys) {
    if (Object.prototype.hasOwnProperty.call(updates, k)) out.push(k);
  }
  return out;
}

// ----------------- routes -----------------
function registerRoutes() {
  // health
  fastify.get('/health', async () => ({ status: 'ok', service: 'todo', version: SERVICE_VERSION }));

  // list
  fastify.get('/api/todos', { preHandler: authenticate }, async (request, reply) => {
    const userId = ensureId(request.user.sub);
    if (!userId) {
      await emitAudit('todo.request.anomaly', { key: '', data: { route: 'GET /api/todos', reason: 'bad_sub' } });
      return reply.code(401).send({ error: { code: 'unauthorized', message: 'Invalid token subject' } });
    }

    const { limit = '20', cursor, status, label, overdue, q } = request.query || {};
    const lim = Math.min(Math.max(parseInt(limit, 10) || 20, 1), 100);

    const filter = { user_id: userId };
    if (cursor) {
      const cid = ensureId(cursor);
      if (!cid) return reply.code(400).send({ error: { code: 'invalid_cursor', message: 'Invalid cursor' } });
      filter._id = { $lt: cid };
    }
    if (status) filter.status = status;
    if (label) filter.labels = label;
    if (overdue === 'true') {
      filter.completed = false;
      filter.due_at = { $ne: null, $lt: new Date() };
    }

    let items;
    if (q && q.trim()) {
      items = await db.collection('todos')
        .find({ ...filter, $text: { $search: q.trim() } }, { projection: { score: { $meta: 'textScore' } } })
        .sort({ score: { $meta: 'textScore' }, created_at: -1 })
        .limit(lim)
        .toArray();
    } else {
      items = await db.collection('todos')
        .find(filter)
        .sort({ created_at: -1, _id: -1 })
        .limit(lim)
        .toArray();
    }

    const next_cursor = items.length ? items[items.length - 1]._id.toString() : null;
    return { items: items.map(formatTodo), next_cursor };
  });

  // create
  fastify.post('/api/todos', { preHandler: authenticate, schema: { body: todoCreateSchema } }, async (request, reply) => {
    const userId = ensureId(request.user.sub);
    if (!userId) {
      await emitAudit('todo.request.anomaly', { key: '', data: { route: 'POST /api/todos', reason: 'bad_sub' } });
      return reply.code(401).send({ error: { code: 'unauthorized', message: 'Invalid token subject' } });
    }

    const { title, description, due_at, labels = [], priority = 'med', checklist = [] } = request.body;

    const normalizedChecklist = checklist.map(it => ({ id: new ObjectId(), text: it.text, done: !!it.done }));
    const initialCompleted = computeParentCompletedFromChecklist(normalizedChecklist, false);

    const todo = {
      user_id: userId,
      title,
      description: description || null,
      completed: initialCompleted,
      status: initialCompleted ? 'done' : 'todo',
      due_at: normalizeDate(due_at),
      labels,
      priority,
      checklist: normalizedChecklist,
      created_at: new Date(),
      updated_at: new Date()
    };

    const result = await db.collection('todos').insertOne(todo);
    await logEvent(userId, 'todo_created', { title, with_checklist: normalizedChecklist.length });

    // Kafka
    await emitEvent('todo.created', {
      key: request.user.sub,
      data: {
        user_id: request.user.sub,
        todo_id: result.insertedId.toString(),
        title,
        status: todo.status,
        completed: todo.completed,
        due_at: todo.due_at,
        labels,
        checklist_count: normalizedChecklist.length
      },
      meta: { trace_id: request.id }
    });

    return { id: result.insertedId.toString() };
  });

  // update
  fastify.patch('/api/todos/:id', {
    preHandler: authenticate,
    schema: { params: idParamSchema, body: todoUpdateSchema }
  }, async (request, reply) => {
    const userId = ensureId(request.user.sub);
    if (!userId) {
      await emitAudit('todo.request.anomaly', { key: '', data: { route: 'PATCH /api/todos/:id', reason: 'bad_sub' } });
      return reply.code(401).send({ error: { code: 'unauthorized', message: 'Invalid token subject' } });
    }

    const todoId = ensureId(request.params.id);
    if (!todoId) return reply.code(400).send({ error: { code: 'invalid_id', message: 'Invalid todo id' } });

    const updates = request.body || {};
    const existing = await db.collection('todos').findOne({ _id: todoId, user_id: userId });
    if (!existing) {
      return reply.code(404).send({ error: { code: 'todo_not_found', message: 'Todo not found' } });
    }

    const reconciled = syncStatusCompleted(existing, updates);
    const updateDoc = {
      updated_at: new Date(),
      ...(typeof updates.title === 'string' ? { title: updates.title } : {}),
      ...(typeof updates.description === 'string' ? { description: updates.description } : {}),
      ...(updates.due_at !== undefined ? { due_at: normalizeDate(updates.due_at) } : {}),
      ...(Array.isArray(updates.labels) ? { labels: updates.labels.slice(0, 10) } : {}),
      ...(updates.priority ? { priority: updates.priority } : {}),
      ...reconciled
    };

    if (reconciled.completed && Array.isArray(existing.checklist) && existing.checklist.length > 0) {
      updateDoc.checklist = existing.checklist.map(it => ({ ...it, done: true }));
    }

    const result = await db.collection('todos').updateOne({ _id: todoId, user_id: userId }, { $set: updateDoc });

    if (reconciled.completed && !existing.completed) {
      await logEvent(userId, 'todo_completed', { title: existing.title, via: 'manual' });
      await emitEvent('todo.completed', {
        key: request.user.sub,
        data: { user_id: request.user.sub, todo_id: request.params.id, via: 'manual' },
        meta: { trace_id: request.id }
      });
    } else {
      await emitEvent('todo.updated', {
        key: request.user.sub,
        data: {
          user_id: request.user.sub,
          todo_id: request.params.id,
          changed_fields: changedFields(existing, updates),
          status: updateDoc.status,
          completed: updateDoc.completed,
          due_at: updateDoc.due_at ?? null
        },
        meta: { trace_id: request.id }
      });
    }

    return { id: todoId.toString(), updated: result.modifiedCount > 0 };
  });

  // delete
  fastify.delete('/api/todos/:id', {
    preHandler: authenticate,
    schema: { params: idParamSchema }
  }, async (request, reply) => {
    const userId = ensureId(request.user.sub);
    if (!userId) {
      await emitAudit('todo.request.anomaly', { key: '', data: { route: 'DELETE /api/todos/:id', reason: 'bad_sub' } });
      return reply.code(401).send({ error: { code: 'unauthorized', message: 'Invalid token subject' } });
    }

    const todoId = ensureId(request.params.id);
    if (!todoId) return reply.code(400).send({ error: { code: 'invalid_id', message: 'Invalid todo id' } });

    const result = await db.collection('todos').deleteOne({ _id: todoId, user_id: userId });
    if (result.deletedCount === 0) {
      return reply.code(404).send({ error: { code: 'todo_not_found', message: 'Todo not found' } });
    }

    await emitEvent('todo.deleted', {
      key: request.user.sub,
      data: { user_id: request.user.sub, todo_id: request.params.id },
      meta: { trace_id: request.id }
    });

    return { id: todoId.toString(), deleted: true };
  });

  // checklist add
  fastify.post('/api/todos/:id/checklist', {
    preHandler: authenticate,
    schema: { params: idParamSchema, body: checklistItemSchema }
  }, async (request, reply) => {
    const userId = ensureId(request.user.sub);
    if (!userId) return reply.code(401).send({ error: { code: 'unauthorized', message: 'Invalid token subject' } });

    const todoId = ensureId(request.params.id);
    if (!todoId) return reply.code(400).send({ error: { code: 'invalid_id', message: 'Invalid todo id' } });

    const { text, done = false } = request.body;
    const item = { id: new ObjectId(), text, done: !!done };

    const upd = await db.collection('todos').updateOne(
      { _id: todoId, user_id: userId },
      { $set: { updated_at: new Date() }, $push: { checklist: item } }
    );
    if (upd.matchedCount === 0) {
      fastify.log.warn({ todoId: todoId.toString(), userId: userId.toString() }, 'todo not found for checklist add');
      return reply.code(404).send({ error: { code: 'todo_not_found', message: 'Todo not found' } });
    }

    const doc = await db.collection('todos').findOne(
      { _id: todoId, user_id: userId },
      { projection: { checklist: 1, completed: 1, status: 1, title: 1 } }
    );

    const parentCompleted = computeParentCompletedFromChecklist(doc.checklist || [], doc.completed);
    if (parentCompleted !== doc.completed) {
      await db.collection('todos').updateOne(
        { _id: todoId, user_id: userId },
        { $set: { completed: parentCompleted, status: parentCompleted ? 'done' : (doc.status || 'todo') } }
      );
      if (parentCompleted) {
        await logEvent(userId, 'todo_completed', { title: doc.title || 'todo', via: 'checklist_all_done' });
        await emitEvent('todo.completed', {
          key: request.user.sub,
          data: { user_id: request.user.sub, todo_id: request.params.id, via: 'checklist_all_done' },
          meta: { trace_id: request.id }
        });
      }
    }

    await emitEvent('todo.checklist.item_added', {
      key: request.user.sub,
      data: { user_id: request.user.sub, todo_id: request.params.id, item_id: item.id.toString(), text, done: !!done },
      meta: { trace_id: request.id }
    });

    return { item: fmtChecklistItem(item) };
  });

  // checklist update (robust id match)
  fastify.patch('/api/todos/:id/checklist/:itemId', {
    preHandler: authenticate,
    schema: {
      params: idItemParamSchema,
      body: { type: 'object', additionalProperties: false, properties: { text: { type: 'string', minLength: 1, maxLength: 200 }, done: { type: 'boolean' } } }
    }
  }, async (request, reply) => {
    const userId = ensureId(request.user.sub);
    if (!userId) return reply.code(401).send({ error: { code: 'unauthorized', message: 'Invalid token subject' } });

    const todoId = ensureId(request.params.id);
    const itemIdObj = ensureId(request.params.itemId);
    const itemIdStr = request.params.itemId;
    if (!todoId || !itemIdStr) return reply.code(400).send({ error: { code: 'invalid_id', message: 'Invalid id' } });

    const { text, done } = request.body || {};

    const todo = await db.collection('todos').findOne({ _id: todoId, user_id: userId });
    if (!todo) return reply.code(404).send({ error: { code: 'todo_not_found', message: 'Todo not found' } });

    const idx = (todo.checklist || []).findIndex(i => {
      if (!i?.id) return false;
      if (typeof i.id.equals === 'function' && itemIdObj) return i.id.equals(itemIdObj);
      try { return i.id.toString() === itemIdStr; } catch { return false; }
    });
    if (idx === -1) return reply.code(404).send({ error: { code: 'item_not_found', message: 'Checklist item not found' } });

    const updatedItem = { ...todo.checklist[idx] };
    if (typeof text === 'string') updatedItem.text = text;
    if (typeof done === 'boolean') updatedItem.done = done;

    const newChecklist = [...(todo.checklist || [])];
    newChecklist[idx] = updatedItem;

    const parentCompleted = computeParentCompletedFromChecklist(newChecklist, todo.completed);
    const setDoc = { checklist: newChecklist, updated_at: new Date(), completed: parentCompleted, status: parentCompleted ? 'done' : (todo.status || 'todo') };

    await db.collection('todos').updateOne({ _id: todoId, user_id: userId }, { $set: setDoc });
    if (parentCompleted && !todo.completed) {
      await logEvent(userId, 'todo_completed', { title: todo.title, via: 'checklist_all_done' });
      await emitEvent('todo.completed', {
        key: request.user.sub,
        data: { user_id: request.user.sub, todo_id: request.params.id, via: 'checklist_all_done' },
        meta: { trace_id: request.id }
      });
    }

    await emitEvent('todo.checklist.item_updated', {
      key: request.user.sub,
      data: { user_id: request.user.sub, todo_id: request.params.id, item_id: itemIdStr, changed_fields: Object.keys(request.body || {}) },
      meta: { trace_id: request.id }
    });

    return { item: fmtChecklistItem(updatedItem), parent_completed: parentCompleted };
  });

  // checklist delete — robust read-modify-write to avoid nested $pull mismatch
  fastify.delete('/api/todos/:id/checklist/:itemId', {
    preHandler: authenticate,
    schema: { params: idItemParamSchema }
  }, async (request, reply) => {
    const userId = ensureId(request.user.sub);
    if (!userId) return reply.code(401).send({ error: { code: 'unauthorized', message: 'Invalid token subject' } });

    const todoId = ensureId(request.params.id);
    const itemIdObj = ensureId(request.params.itemId);
    const itemIdStr = request.params.itemId;
    if (!todoId || !itemIdStr) return reply.code(400).send({ error: { code: 'invalid_id', message: 'Invalid id' } });

    // fetch doc
    const todo = await db.collection('todos').findOne(
      { _id: todoId, user_id: userId },
      { projection: { checklist: 1, completed: 1, status: 1, title: 1 } }
    );
    if (!todo) return reply.code(404).send({ error: { code: 'todo_not_found', message: 'Todo not found' } });

    const checklist = Array.isArray(todo.checklist) ? todo.checklist : [];
    const idx = checklist.findIndex(i => {
      if (!i?.id) return false;
      if (typeof i.id.equals === 'function' && itemIdObj) return i.id.equals(itemIdObj);
      try { return i.id.toString() === itemIdStr; } catch { return false; }
    });
    if (idx === -1) {
      return reply.code(404).send({ error: { code: 'item_not_found', message: 'Checklist item not found' } });
    }

    const newChecklist = checklist.slice(0, idx).concat(checklist.slice(idx + 1));
    const parentCompleted = computeParentCompletedFromChecklist(newChecklist, false);

    await db.collection('todos').updateOne(
      { _id: todoId, user_id: userId },
      { $set: { checklist: newChecklist, updated_at: new Date(), completed: parentCompleted, status: parentCompleted ? 'done' : (todo.status || 'todo') } }
    );

    await emitEvent('todo.checklist.item_deleted', {
      key: request.user.sub,
      data: { user_id: request.user.sub, todo_id: request.params.id, item_id: itemIdStr },
      meta: { trace_id: request.id }
    });

    if (parentCompleted && !todo.completed) {
      await emitEvent('todo.completed', {
        key: request.user.sub,
        data: { user_id: request.user.sub, todo_id: request.params.id, via: 'checklist_all_done' },
        meta: { trace_id: request.id }
      });
    }

    return { deleted: true, parent_completed: parentCompleted };
  });
}

// ----------------- global error handler -----------------
fastify.setErrorHandler(async (error, request, reply) => {
  fastify.log.error({ err: error, url: request.url });
  if (error.validation) {
    await emitAudit('todo.request.anomaly', { key: request.user?.sub || '', data: { route: request.url, reason: 'validation_error' } });
    return reply.code(400).send({ error: { code: 'validation_error', message: 'Invalid input data' } });
  }
  await emitAudit('todo.request.anomaly', { key: request.user?.sub || '', data: { route: request.url, reason: 'internal_error' } });
  return reply.code(500).send({ error: { code: 'internal_error', message: 'Internal server error' } });
});

// ----------------- bootstrap -----------------
async function start() {
  try {
    await fastify.register(cors, { origin: CORS_ORIGINS.length ? CORS_ORIGINS : true, credentials: true });
    await fastify.register(jwt, {
      secret: { public: publicKey },
      verify: { algorithms: ['RS256'], issuer: JWT_ISSUER, audience: JWT_AUDIENCE }
    });

    mongoClient = new MongoClient(MONGO_URI);
    await mongoClient.connect();
    db = mongoClient.db(DB_NAME);

    // verify connection
    await db.admin().ping();
    fastify.log.info(`Connected to MongoDB database: ${DB_NAME}`);

    // indexes
    try {
      await db.collection('todos').createIndex({ user_id: 1, created_at: -1 });
      await db.collection('todos').createIndex({ user_id: 1, due_at: 1 });
      await db.collection('todos').createIndex({ user_id: 1, labels: 1 });
      await db.collection('todos').createIndex({ title: 'text', description: 'text', 'checklist.text': 'text' });
      await db.collection('todos').createIndex({ _id: 1, user_id: 1 });
      fastify.log.info('Database indexes created or already exist');
    } catch (indexErr) {
      fastify.log.warn({ err: indexErr }, 'Index creation warning');
    }

    // Kafka
    const k = buildKafka();
    if (k) {
      kafkaProducer = k.producer({ allowAutoTopicCreation: false });
      try {
        await kafkaProducer.connect();
        fastify.log.info('Kafka producer connected for todo-service');
      } catch (err) {
        fastify.log.warn({ err }, 'Kafka producer connect failed; continuing without Kafka');
        kafkaProducer = null;
      }
    } else {
      fastify.log.info('KAFKA_BROKERS not set; Kafka disabled for todo-service');
    }

    registerRoutes();

    await fastify.listen({ host: '0.0.0.0', port: PORT });
    fastify.log.info(`Todo service listening on port ${PORT}`);
  } catch (err) {
    fastify.log.error({ err }, 'Failed to start server');
    console.error('Detailed error:', err);
    process.exit(1);
  }
}

process.on('SIGINT', async () => {
  fastify.log.info('SIGINT received, shutting down');
  try { await fastify.close(); } finally {
    if (mongoClient) await mongoClient.close();
    if (kafkaProducer) { try { await kafkaProducer.disconnect(); } catch {}
    }
    process.exit(0);
  }
});
process.on('SIGTERM', async () => {
  fastify.log.info('SIGTERM received, shutting down');
  try { await fastify.close(); } finally {
    if (mongoClient) await mongoClient.close();
    if (kafkaProducer) { try { await kafkaProducer.disconnect(); } catch {}
    }
    process.exit(0);
  }
});

start();
