// database/mongo-init.js
// Idempotent bootstrap for the 'app' database used by Auth, Todo, Report-user, Admin.
// Creates app user, collections, and all indexes required for Kafka integration:
// - Outbox (auth/todo) for at-least-once producers
// - Processed events for consumer de-dup
// - Materialized views for reporting/admin
// - Sessions with TTL, DLQ, and rich events indexes

(function () {
  // ---------- DB select ----------
  var dbName = 'app';
  db = db.getSiblingDB(dbName);

  // ---------- App user (works only when auth is enabled) ----------
  try {
    if (!db.getUser('appuser')) {
      db.createUser({
        user: 'appuser',
        pwd: 'appsecret',
        roles: [{ role: 'readWrite', db: dbName }]
      });
      print('[init] Created user appuser on db ' + dbName);
    } else {
      print('[init] User appuser already exists');
    }
  } catch (e) {
    print('[init][warn] createUser skipped: ' + e.message);
  }

  // ---------- Helpers ----------
  function ensureIndexes(coll, indexes) {
    indexes.forEach(function (ix) {
      try {
        db.getCollection(coll).createIndex(ix.keys, ix.opts || {});
      } catch (e) {
        print('[init][warn] index on ' + coll + ' failed: ' + e.message);
      }
    });
  }
  function ensureCollection(name, opts) {
    try {
      if (!db.getCollectionNames().includes(name)) {
        db.createCollection(name, opts || {});
        print('[init] Created collection ' + name);
      }
    } catch (e) {
      print('[init][warn] createCollection ' + name + ' skipped: ' + e.message);
    }
  }

  // ---------- Core domain collections ----------
  ensureCollection('users');
  ensureCollection('todos');
  ensureCollection('events');          // raw trail used by services
  ensureCollection('refresh_tokens');  // refresh token store with TTL on exp

  // users
  ensureIndexes('users', [
    { keys: { email: 1 }, opts: { unique: true } },
    { keys: { role: 1 } }
  ]);

  // todos (text search + common filters)
  ensureIndexes('todos', [
    { keys: { user_id: 1, created_at: -1 } },
    { keys: { user_id: 1, due_at: 1 } },
    { keys: { labels: 1 } },
    { keys: { title: 'text', description: 'text', 'checklist.text': 'text' } },
    { keys: { _id: 1, user_id: 1 } }
  ]);

  // events (rich query + idempotency)
  ensureIndexes('events', [
    { keys: { user_id: 1, ts: -1 } },
    { keys: { type: 1, ts: -1 } },
    { keys: { type: 1, user_id: 1, ts: -1 } },
    { keys: { event_id: 1 }, opts: { unique: true, sparse: true } }
  ]);

  // refresh_tokens (revoke + TTL)
  ensureIndexes('refresh_tokens', [
    { keys: { jti: 1 }, opts: { unique: true } },
    { keys: { user_id: 1, revoked: 1 } },
    // expire exactly at 'exp' timestamp
    { keys: { exp: 1 }, opts: { expireAfterSeconds: 0 } }
  ]);

  // ---------- Outbox (for producers: auth, todo) ----------
  // Schema (logical): { event_id, topic, key, payload, status, attempts, next_attempt_at, ts, last_error? }
  ensureCollection('outbox_auth');
  ensureCollection('outbox_todo');

  ensureIndexes('outbox_auth', [
    { keys: { event_id: 1 }, opts: { unique: true } },
    { keys: { status: 1, next_attempt_at: 1 } },
    { keys: { ts: -1 } }
  ]);
  ensureIndexes('outbox_todo', [
    { keys: { event_id: 1 }, opts: { unique: true } },
    { keys: { status: 1, next_attempt_at: 1 } },
    { keys: { ts: -1 } }
  ]);

  // ---------- Consumer idempotency ----------
  // processed_events: de-dup store → exactly-once effect
  ensureCollection('processed_events');
  ensureIndexes('processed_events', [
    { keys: { consumer: 1, event_id: 1 }, opts: { unique: true } },
    { keys: { first_seen: -1 } }
  ]);

  // ---------- Report-user read models ----------
  // counters: { user_id, total, completed, pending }
  // daily:    { user_id, date(YYYY-MM-DD), count, completed }
  // meta:     { user_id, last_activity }
  ensureCollection('reports_user_counters');
  ensureCollection('reports_user_daily');
  ensureCollection('reports_user_meta');

  ensureIndexes('reports_user_counters', [
    { keys: { user_id: 1 }, opts: { unique: true } }
  ]);
  ensureIndexes('reports_user_daily', [
    { keys: { user_id: 1, date: 1 }, opts: { unique: true } },
    { keys: { date: 1 } }
  ]);
  ensureIndexes('reports_user_meta', [
    { keys: { user_id: 1 }, opts: { unique: true } }
  ]);

  // ---------- Admin read models ----------
  // metrics_daily: { day: 'YYYY-MM-DD', new_users, todos_created, todos_completed, failed_logins, other_events }
  ensureCollection('admin_metrics_daily');
  ensureIndexes('admin_metrics_daily', [
    { keys: { day: 1 }, opts: { unique: true } }
  ]);

  // anomalies (optional): { type, window_start, window_end, score, details }
  ensureCollection('admin_anomalies');
  ensureIndexes('admin_anomalies', [
    { keys: { type: 1, window_start: -1 } },
    { keys: { window_end: -1 } }
  ]);

  // admin_sessions: { user_id, jti, exp, revoked?, revoked_at? }
  ensureCollection('admin_sessions');
  ensureIndexes('admin_sessions', [
    { keys: { user_id: 1, jti: 1 }, opts: { unique: true } },
    // expire when 'exp' time passes
    { keys: { exp: 1 }, opts: { expireAfterSeconds: 0 } }
  ]);

  // ---------- DLQ (dead letter) ----------
  // events_dlq: { source_topic, value, ts, err }
  ensureCollection('events_dlq');
  ensureIndexes('events_dlq', [
    { keys: { source_topic: 1, ts: -1 } },
    { keys: { ts: -1 } }
  ]);

  print('[init] Mongo bootstrap completed for db=' + dbName);
})();
