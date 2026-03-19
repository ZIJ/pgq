# pgq — PostgreSQL as a Message Queue

## Why This Exists

Every team using Supabase or managed Postgres eventually builds the same thing: a `jobs` table with a `status` column, a polling loop, and a prayer that two workers don't grab the same row. It works, but it's ad-hoc, fragile, and ugly.

Meanwhile, standing up SQS/Pub-Sub/RabbitMQ for a moderate workload feels like overkill — another service to provision, monitor, pay for, and connect to. If you already have Postgres, you already have a capable queue engine. You just need a clean interface on top of it.

**pgq** is that interface: a thin, opinionated layer that turns Postgres into a proper message queue with first-class CLI and SDK support.

### When pgq Is the Right Choice

- You already run Postgres (especially Supabase / Neon / managed)
- Moderate throughput — hundreds to low-thousands of messages/sec
- You want **transactional enqueue**: publish a message in the same transaction that writes your business data (this is the killer feature no external queue can match)
- Simplicity matters more than extreme scale
- You don't want to operate another piece of infrastructure

### When pgq Is NOT the Right Choice

- Sustained millions of messages/sec → Kafka, Redpanda
- Complex routing, fanout, topic hierarchies → RabbitMQ, NATS
- Queue must survive database downtime → dedicated queue service
- Consumers are in environments that can't hold a Postgres connection

Being honest about these boundaries is important. pgq should be great at what it does, not pretend to be a general-purpose message broker.

---

## Core Design Decisions

### 1. Table-Per-Queue vs Single Table

**Decision: Table-per-queue**, with a registry/metadata table.

| | Single Table | Table-Per-Queue |
|---|---|---|
| Schema simplicity | Simpler — one migration | More DDL management |
| Isolation | All queues compete for vacuum, indexes | Independent vacuum, indexes, autovacuum tuning |
| Contention | Hot table under load | Spread across tables |
| Retention policies | Awkward (partitioning by queue name + time) | Natural (per-table partitioning or simple DELETE) |
| Cross-queue queries | Easy | Requires UNION or registry query |

**Why table-per-queue wins:** Queue tables have extreme write-and-delete churn. Postgres VACUUM must clean up dead tuples, and a single hot table with mixed queues means vacuum contention, index bloat, and unpredictable latency. Isolating queues means each can be vacuumed, partitioned, and tuned independently. The cost is more DDL — but the CLI/SDK handles that, so the user never sees it.

**Schema layout:**

```
pgq.meta_queues          — registry of all queues + config
pgq.q_{queue_name}       — one table per queue (messages)
pgq.dlq_{queue_name}     — dead-letter table per queue
pgq.q_{queue_name}_archived — optional archive partition
```

Using a `pgq` schema keeps everything namespaced and out of the user's `public` schema.

### 2. The Dequeue Query — The Heart of pgq

This is the critical operation that makes Postgres viable as a queue:

```sql
WITH claimed AS (
  SELECT id
  FROM pgq.q_{queue_name}
  WHERE visible_after <= now()
  ORDER BY id          -- FIFO ordering
  LIMIT $batch_size
  FOR UPDATE SKIP LOCKED
)
UPDATE pgq.q_{queue_name} q
SET
  status = 'claimed',
  visible_after = now() + $visibility_timeout,
  attempt_count = attempt_count + 1,
  claimed_at = now(),
  claimed_by = $consumer_id
FROM claimed
WHERE q.id = claimed.id
RETURNING q.*;
```

**Key Postgres features leveraged:**

- **`FOR UPDATE SKIP LOCKED`** (PG 9.5+): Multiple consumers run this query concurrently. Each one locks different rows. No blocking, no contention, no double-delivery. This single feature is what makes Postgres-as-queue viable.
- **CTE + UPDATE + RETURNING**: Atomic claim-and-return in one round-trip. No race between "find a message" and "mark it claimed."
- **`visible_after` instead of `status` column for dispatch**: A message is available when `visible_after <= now()`. No need for a separate status check. After claiming, `visible_after` is pushed forward by the visibility timeout. If the consumer crashes, the message automatically becomes visible again when the timeout expires. Simple, elegant, self-healing.

**Tradeoff — do we even need a `status` column?**

We could operate entirely on `visible_after` (available = `visible_after <= now()`, claimed = `visible_after > now()`). But a status column adds clarity for observability and makes certain queries (count by status, find all failed) much easier. Cost is one extra column update. Worth it.

**Statuses:** `available`, `claimed`, `dead` (moved to DLQ after max retries).

Messages that are successfully processed are **deleted** (or archived), not marked as "completed." This keeps the active table small and vacuum-friendly.

### 3. LISTEN/NOTIFY for Low-Latency Delivery

Polling is the simplest consumption model but has an inherent latency/load tradeoff: poll frequently and waste connections, or poll infrequently and delay delivery.

**Decision: Use LISTEN/NOTIFY as a fast-path hint, with polling as fallback.**

When a message is enqueued:
```sql
NOTIFY pgq_{queue_name};
```

Consumers LISTEN on that channel. When notified, they immediately run the dequeue query. If nothing arrives (due to races or lost notifications), they fall back to polling on a configurable interval (default: 1s).

**Why this hybrid approach:**

- LISTEN/NOTIFY is "best effort" — notifications are lost if no one is listening, and the payload size is limited to 8KB. So we never put the message body in the notification, just signal "something's waiting."
- A consumer that just started might have missed notifications for messages already in the queue — polling catches those.
- Under load, a single NOTIFY wakes all listeners, which then race to dequeue (thundering herd). But SKIP LOCKED means they don't block each other, just some get zero rows. At very high consumer counts, adaptive polling may be more efficient.

**PgBouncer / connection pooler caveat:** LISTEN/NOTIFY requires a dedicated (non-pooled) connection. In pooled environments, pgq should detect this and fall back to polling-only mode with a warning.

### 4. Visibility Timeout and At-Least-Once Delivery

**Delivery guarantee: At-least-once.**

When a consumer claims a message, it gets a **visibility timeout** (default: 30s). The consumer must acknowledge (ack) the message before the timeout expires. If it doesn't (crash, slow processing), the message becomes visible again and will be delivered to another consumer.

This means:
- Consumers must be idempotent (or use external dedup)
- Messages include an `attempt_count` for consumers that want to behave differently on retries
- Consumers can **extend** the visibility timeout if they need more time (heartbeat pattern)

**Why not exactly-once?** True exactly-once is impossible in a distributed system without two-phase commit. At-least-once with idempotent consumers is the industry standard pattern (SQS, Pub/Sub, etc.) and the right default. The one place pgq has an advantage: if your consumer writes its result back to the *same* Postgres database, you can ack the message in the same transaction as the result write — giving you effectively-exactly-once processing for that specific case. This should be documented and highlighted as a key differentiator.

### 5. Dead Letter Queue (DLQ)

After `max_retries` failed attempts (default: 3), messages are moved to `pgq.dlq_{queue_name}`.

DLQ messages retain:
- Original payload
- All attempt timestamps
- Last error (if the consumer provided one via nack-with-reason)
- Original queue metadata

**DLQ operations:**
- Inspect: list/peek at failed messages
- Retry: move back to the source queue (one or all)
- Purge: delete from DLQ

DLQ is a separate table (not a status in the main table) to keep the main queue table lean.

### 6. Message Schema

```sql
CREATE TABLE pgq.q_{queue_name} (
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  payload       JSONB NOT NULL,
  visible_after TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  claimed_at    TIMESTAMPTZ,
  claimed_by    TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  metadata      JSONB          -- optional: tracing, correlation IDs, etc.
);
```

**Index strategy:**

```sql
-- THE critical index: find available messages fast, ignore everything else
CREATE INDEX idx_{queue_name}_available
  ON pgq.q_{queue_name} (visible_after)
  WHERE visible_after <= now();  -- partial index on available messages
```

Wait — partial indexes with `now()` don't work as you'd expect. The `now()` is evaluated at CREATE INDEX time, not query time. This is a common mistake.

**Corrected approach:**

```sql
-- Non-partial index on visible_after; the query planner uses it
-- effectively with the WHERE visible_after <= now() predicate
CREATE INDEX idx_{queue_name}_dispatch
  ON pgq.q_{queue_name} (visible_after ASC, id ASC);
```

This index serves the dequeue query's `WHERE visible_after <= now() ORDER BY id` pattern. As messages are claimed (visible_after pushed to the future) or deleted, the "hot" portion of the index stays small — it's effectively self-pruning as long as consumers keep up.

**Why JSONB for payload?**

- Flexible: any shape of message without schema migrations
- Queryable: can filter/search payloads when debugging
- Indexable: can add GIN indexes on payload fields if needed
- Native to the Postgres ecosystem (no serialization/deserialization surprises)
- TypeScript/JSON alignment: payloads from TS SDK are already JSON

**Why not BYTEA or TEXT?** JSONB gives us queryability for free. If someone needs raw bytes, they can base64 into a JSON string. The 99% case is structured data.

### 7. Queue Configuration

Stored in the registry table:

```sql
CREATE TABLE pgq.meta_queues (
  name              TEXT PRIMARY KEY,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  visibility_timeout INTERVAL NOT NULL DEFAULT '30 seconds',
  max_retries       INTEGER NOT NULL DEFAULT 3,
  retention_period  INTERVAL,    -- auto-delete archived messages after this
  dlq_name          TEXT,        -- NULL = auto-create pgq.dlq_{name}
  paused            BOOLEAN NOT NULL DEFAULT false,
  config            JSONB        -- extensible config bag
);
```

**Pause/resume:** Setting `paused = true` makes the dequeue query return nothing. Messages continue to be enqueued (so producers aren't blocked), but consumers get no work. Useful for operational scenarios.

### 8. Delayed Messages and Scheduling

Delayed messages are free — just set `visible_after` to a future timestamp:

```sql
INSERT INTO pgq.q_emails (payload, visible_after)
VALUES ($1, now() + interval '10 minutes');
```

No separate mechanism needed. The dequeue query already filters on `visible_after <= now()`, so delayed messages are invisible until their time comes.

This also enables simple **scheduled/cron-style** use cases: a recurring job inserts the next message with a future `visible_after` as part of acking the current one.

### 9. Autovacuum Tuning

Queue tables have a very specific access pattern: insert, update (claim), delete (ack). This creates a lot of dead tuples. Default autovacuum settings are tuned for general OLTP workloads and will be too lazy for queue tables.

**pgq should automatically set per-table autovacuum parameters on queue creation:**

```sql
ALTER TABLE pgq.q_{queue_name} SET (
  autovacuum_vacuum_scale_factor = 0.01,     -- vacuum after 1% dead tuples (default 20%)
  autovacuum_vacuum_cost_delay = 2,          -- more aggressive vacuum pacing
  autovacuum_analyze_scale_factor = 0.01
);
```

This is a significant operational detail that most ad-hoc "Postgres as queue" setups miss, and a major reason they degrade over time.

### 10. Priority Queues

**Decision: Not in v1, but design for it.**

Priority can be added later by changing the dequeue ORDER BY from `id` (FIFO) to `(priority, id)` with a corresponding index. The schema can include an optional `priority INTEGER DEFAULT 0` column from the start (costs nothing if unused).

For v1, FIFO by insertion order is the right default. Priority adds cognitive overhead and most queue use cases don't need it.

---

## API Surface — TypeScript SDK

### Design Principles

1. **Connection-based, not HTTP-based.** pgq talks to Postgres directly. No REST API, no intermediate server. The SDK is a thin query layer.
2. **Type-safe payloads.** TypeScript generics on queue handles so `send` and `receive` are typed.
3. **Minimal API.** Don't wrap every Postgres concept. The basic flow is: create queue, send message, receive message, ack/nack. Everything else is secondary.
4. **Transaction-aware.** Allow passing a transaction/client so enqueue can participate in application transactions.

### API Design

```typescript
import { PGQ } from 'pgq'

// --- Initialize ---
const pgq = new PGQ({
  connectionString: 'postgres://...',
  // OR
  pool: existingPgPool,  // reuse app's connection pool
})

// --- Queue Management ---
await pgq.createQueue('emails', {
  visibilityTimeout: 30,   // seconds, default 30
  maxRetries: 3,            // default 3
  retentionDays: 7,         // archive cleanup, optional
})

await pgq.deleteQueue('emails')     // drops table, requires confirmation flag
await pgq.pauseQueue('emails')      // stop delivery
await pgq.resumeQueue('emails')     // resume delivery
await pgq.listQueues()              // returns QueueInfo[]
await pgq.queueStats('emails')      // depth, in-flight, dlq count, etc.

// --- Send ---
await pgq.send('emails', {
  to: 'user@example.com',
  subject: 'Welcome',
})

await pgq.send('emails', payload, {
  delay: 60,               // visible after 60 seconds
  metadata: { traceId: 'abc-123' },
})

await pgq.sendBatch('emails', [msg1, msg2, msg3])  // single INSERT

// --- Receive (Pull) ---
const messages = await pgq.receive('emails', {
  count: 5,                 // max messages to claim, default 1
  visibilityTimeout: 60,    // override per-receive, optional
})

for (const msg of messages) {
  msg.id          // bigint
  msg.payload     // typed if using generic
  msg.attemptCount
  msg.metadata

  await msg.ack()                  // done — delete message
  await msg.nack()                 // return to queue immediately
  await msg.nack({ reason: '...' })  // return with error context
  await msg.extend(30)             // extend visibility by 30s
}

// --- Subscribe (Push / Long-running Consumer) ---
const consumer = pgq.subscribe('emails', async (msg) => {
  await sendEmail(msg.payload)
  await msg.ack()
  // if handler throws, auto-nack
}, {
  concurrency: 5,          // process up to 5 messages concurrently
  pollInterval: 1000,      // fallback poll interval in ms
  // LISTEN/NOTIFY used automatically when available
})

// Graceful shutdown
await consumer.stop()   // finish in-flight, stop receiving

// --- Typed Queues ---
interface EmailJob {
  to: string
  subject: string
  body: string
}

// Type parameter flows through to send/receive
await pgq.send<EmailJob>('emails', {
  to: 'user@example.com',
  subject: 'Hello',
  body: '...',
})

const msgs = await pgq.receive<EmailJob>('emails')
msgs[0].payload.to  // string, typed

// --- Transaction Integration ---
// THE killer feature: enqueue inside your app's transaction
await pgq.withTransaction(async (tx) => {
  await tx.query('INSERT INTO orders (...) VALUES (...)')
  await pgq.send('order-notifications', orderPayload, { tx })
  // both commit or both rollback — impossible with external queues
})

// Or with an existing transaction/client:
await pgq.send('order-notifications', payload, { client: existingPgClient })

// --- DLQ ---
const deadMessages = await pgq.dlq('emails').list({ limit: 10 })
await pgq.dlq('emails').retry(deadMessages[0].id)
await pgq.dlq('emails').retryAll()
await pgq.dlq('emails').purge()
```

### Typed Queue Handle (Alternative API)

For projects that prefer a handle-based pattern:

```typescript
const emailQueue = pgq.queue<EmailJob>('emails')

await emailQueue.send({ to: '...', subject: '...', body: '...' })
const msgs = await emailQueue.receive({ count: 5 })
emailQueue.subscribe(handler, { concurrency: 3 })
```

**Decision: Support both patterns.** The string-based `pgq.send('emails', ...)` is simple and good for scripts. The handle-based `pgq.queue('emails')` is better for application code with types. Both are thin wrappers over the same internal queries.

---

## API Surface — CLI

### Design Principles

1. **Single binary, zero dependencies** (Go, statically compiled)
2. **Connect via standard Postgres env vars** (`DATABASE_URL`, `PGHOST`, etc.) or `--connection` flag
3. **Human-friendly output by default, JSON with `--json`** for scripting
4. **Subcommand structure** following modern CLI conventions

### Commands

```
pgq init [--database-url]
    Set up pgq schema and metadata tables in the target database.
    Idempotent — safe to run multiple times.

pgq migrate
    Run any pending pgq schema migrations.
    For version upgrades.

pgq destroy --yes-i-mean-it
    Remove all pgq tables, queues, and schema. Nuclear option.

--- Queue Management ---

pgq queue create <name> [--visibility-timeout=30s] [--max-retries=3] [--retention=7d]
    Create a new queue.

pgq queue list
    List all queues with basic stats (depth, consumers, created).

pgq queue info <name>
    Detailed queue info: depth, in-flight, DLQ count, config, table size.

pgq queue pause <name>
    Pause delivery (messages still accepted, not dispatched).

pgq queue resume <name>

pgq queue purge <name> --yes
    Delete all messages from queue. Queue still exists.

pgq queue drop <name> --yes
    Delete queue and all its data.

pgq queue set <name> <key> <value>
    Update queue config (e.g., pgq queue set emails visibility-timeout 60s).

--- Message Operations ---

pgq send <queue> <payload>
    Send a message. Payload is JSON string or @filename.
    --delay=10s          delay visibility
    --metadata='{"k":"v"}'

pgq send <queue> --stdin
    Read payload from stdin (for piping).

pgq receive <queue>
    Claim and print one message. Useful for debugging/scripting.
    --count=5            claim up to N
    --timeout=30s        visibility timeout override
    --wait=5s            long-poll: wait up to 5s for a message

pgq ack <queue> <message-id>
    Acknowledge a message (delete it).

pgq nack <queue> <message-id>
    Return a message to the queue.
    --reason="..."

pgq peek <queue>
    View next message(s) WITHOUT claiming.
    --count=5

--- Dead Letter Queue ---

pgq dlq list <queue>
    List messages in the dead-letter queue.
    --limit=20

pgq dlq peek <queue> <message-id>
    View a specific dead-letter message with full attempt history.

pgq dlq retry <queue> <message-id>
    Move a message back to the source queue.

pgq dlq retry <queue> --all
    Retry all dead-letter messages.

pgq dlq purge <queue> --yes
    Delete all dead-letter messages.

--- Monitoring ---

pgq stats [queue]
    Live stats: enqueue/dequeue rate, depth over time, DLQ growth.
    Without queue name: summary across all queues.

pgq monitor
    TUI dashboard (stretch goal). Live-updating queue depths, consumer
    counts, throughput. Think `htop` for your queues.
```

### CLI UX Details

- `pgq receive` outputs message as JSON to stdout. When used interactively, adds a reminder: "Run `pgq ack emails 42` to acknowledge"
- `pgq send` accepts `@filename` syntax like curl: `pgq send emails @payload.json`
- All destructive operations require `--yes` flag or interactive confirmation
- `--json` flag on any command for machine-readable output
- Exit codes: 0 = success, 1 = error, 2 = no messages (for `receive` in scripts)

---

## Internal Architecture

### Schema Initialization (`pgq init`)

```sql
CREATE SCHEMA IF NOT EXISTS pgq;

CREATE TABLE pgq.meta_queues (
  name                TEXT PRIMARY KEY,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  visibility_timeout  INTERVAL NOT NULL DEFAULT '30 seconds',
  max_retries         INTEGER NOT NULL DEFAULT 3,
  retention_period    INTERVAL,
  dlq_name            TEXT,
  paused              BOOLEAN NOT NULL DEFAULT false,
  config              JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE pgq.meta_migrations (
  version    INTEGER PRIMARY KEY,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Queue Creation (`pgq queue create`)

```sql
-- Main queue table
CREATE TABLE pgq.q_{name} (
  id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  payload        JSONB NOT NULL,
  visible_after  TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  claimed_at     TIMESTAMPTZ,
  claimed_by     TEXT,
  attempt_count  INTEGER NOT NULL DEFAULT 0,
  metadata       JSONB
);

-- Dequeue index
CREATE INDEX ON pgq.q_{name} (visible_after ASC, id ASC);

-- Autovacuum tuning for high-churn queue pattern
ALTER TABLE pgq.q_{name} SET (
  autovacuum_vacuum_scale_factor = 0.01,
  autovacuum_vacuum_cost_delay = 2,
  autovacuum_analyze_scale_factor = 0.01
);

-- Dead letter queue
CREATE TABLE pgq.dlq_{name} (
  id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  original_id     BIGINT NOT NULL,
  payload         JSONB NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL,     -- from original message
  dead_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  attempt_count   INTEGER NOT NULL,
  last_error      TEXT,
  metadata        JSONB
);

-- Register
INSERT INTO pgq.meta_queues (name, ...) VALUES (...);

-- Notification function
CREATE OR REPLACE FUNCTION pgq.notify_{name}() RETURNS trigger AS $$
BEGIN
  PERFORM pg_notify('pgq_{name}', '');
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_notify_{name}
  AFTER INSERT ON pgq.q_{name}
  FOR EACH STATEMENT        -- per-statement, not per-row, to reduce notification spam
  EXECUTE FUNCTION pgq.notify_{name}();
```

### Dequeue Flow (Detailed)

```
Consumer calls receive(queue, count, timeout)
  │
  ├─ Build query:
  │    WITH claimed AS (
  │      SELECT id FROM pgq.q_{name}
  │      WHERE visible_after <= now()
  │      ORDER BY id
  │      LIMIT $count
  │      FOR UPDATE SKIP LOCKED
  │    )
  │    UPDATE pgq.q_{name} ...
  │    RETURNING *
  │
  ├─ Execute query (single round-trip)
  │
  ├─ If rows returned → return messages to consumer
  │
  └─ If no rows → return empty array
       (subscribe mode: wait for NOTIFY or poll interval, retry)
```

### Ack Flow

```sql
-- Simple DELETE — message is gone
DELETE FROM pgq.q_{name} WHERE id = $1 AND claimed_by = $consumer_id;
```

**Why DELETE, not status update?** The queue table should only contain messages that still need processing. Keeping completed messages around bloats the table and the index. If audit/history is needed, use an optional archive table or WAL-based replication.

### Nack Flow

```sql
UPDATE pgq.q_{name}
SET
  visible_after = now(),   -- immediately available again
  claimed_at = NULL,
  claimed_by = NULL
WHERE id = $1;
```

### DLQ Promotion (on max retries exceeded)

```sql
-- In the dequeue query, after incrementing attempt_count:
-- If attempt_count > max_retries, move to DLQ instead of returning

WITH moved AS (
  DELETE FROM pgq.q_{name}
  WHERE id = $1
  RETURNING *
)
INSERT INTO pgq.dlq_{name} (original_id, payload, created_at, attempt_count, last_error, metadata)
SELECT id, payload, created_at, attempt_count, $error, metadata
FROM moved;
```

### Consumer Group / Partitioned Consumption

Not in v1, but worth noting the path:

Partitioned consumption (e.g., "process all messages for user X on the same consumer") can be achieved by adding a `partition_key` column and including `partition_key % N = $consumer_partition` in the WHERE clause. The `SKIP LOCKED` approach means this isn't strictly necessary for correctness (no double-processing), but it enables ordered processing per entity.

---

## Performance Characteristics

### Expected Throughput

Based on published benchmarks and the patterns used:

- **Single consumer:** 5,000–10,000 msg/sec on modest hardware
- **Multiple consumers:** Scales linearly with consumer count up to Postgres connection limits, because SKIP LOCKED eliminates contention
- **Enqueue:** Limited by Postgres INSERT throughput — 10,000–50,000 msg/sec depending on payload size and disk
- **Batch operations:** Significantly faster per-message than individual inserts

### Bottlenecks and Mitigations

| Bottleneck | Mitigation |
|---|---|
| Index bloat from high churn | Aggressive autovacuum settings (set automatically) |
| Table bloat from completed messages | DELETE on ack, not status update |
| NOTIFY thundering herd | Per-statement trigger (not per-row), adaptive polling at high consumer counts |
| Connection pool exhaustion | Dedicated LISTEN connection + pooled query connections |
| Large payloads | Document payload size guidance; for large payloads, store in S3/GCS and put the reference in the message |
| Long-running visibility timeouts holding tuples | Document heartbeat/extend pattern |

### Comparison with External Queues

| Feature | pgq | SQS | Cloud Pub/Sub | RabbitMQ |
|---|---|---|---|---|
| Extra infra needed | No | Yes | Yes | Yes |
| Transactional enqueue | Yes | No | No | No |
| Latency (p50) | ~5ms | ~20ms | ~30ms | ~5ms |
| Max throughput | ~10K/sec | ~3K/sec* | ~100K/sec | ~30K/sec |
| Ordering | Strict FIFO | Best-effort | Per-key | Per-queue |
| Dead letter queue | Built-in | Built-in | Built-in | Plugin |
| Exactly-once | Effectively (same-DB) | No | Yes (Dataflow) | No |

*SQS per-queue; higher with sharding

---

## Open Questions

### 1. Queue Name Validation

Queue names become SQL identifiers (`pgq.q_{name}`). Need to restrict to `[a-z][a-z0-9_-]*`, max length ~50 chars. Reject anything that would need quoting.

### 2. Message Size Limits

JSONB can technically hold ~1GB. Should we enforce a limit? Probably yes — a configurable max (default 1MB?) to prevent accidental large payloads from degrading queue performance. Large payloads should use claim-check pattern (store payload externally, enqueue reference).

### 3. Archival Strategy

Options:
- **A)** Delete on ack (current design) — simple, clean
- **B)** Move to archive table on ack — auditability, but doubles write cost
- **C)** Optional: user configures per-queue whether to archive

Leaning toward (C) with default (A). Archive is opt-in.

### 4. Metrics / Observability

Should pgq expose Prometheus metrics? A `/metrics` endpoint implies an HTTP server, which contradicts the "no extra services" philosophy. Options:
- **SQL views** for stats (`pgq.stats_*`) — queryable, no extra infra
- **Log output** from consumers with structured metrics
- Optional **sidecar** or built-in Prometheus exporter (stretch goal)

Leaning toward SQL views as the primary interface, matching the "Postgres is the infra" philosophy.

### 5. Multi-Tenant / Row-Level Security

For Supabase users: should pgq support RLS on queue tables? This would allow using Supabase's auth to control who can send/receive from which queues. Interesting but complex — defer to post-v1.

### 6. SDK Package Name

`pgq` is likely taken on npm. Alternatives: `@pgq/client`, `postgres-queue`, `pgq-js`. Need to check availability.

---

## Implementation Phases

### Phase 1 — Core
- Schema management (init, migrate)
- Queue CRUD
- Send / receive / ack / nack
- DLQ basics
- TypeScript SDK with pull-based consumption
- CLI with all basic commands

### Phase 2 — Production Readiness
- LISTEN/NOTIFY push-based consumption
- Batch operations
- Visibility timeout extension (heartbeat)
- Connection pooler detection and fallback
- Comprehensive error handling
- Archive support

### Phase 3 — Operational Polish
- CLI `monitor` TUI
- SQL stats views
- Delayed messages in SDK
- Graceful consumer shutdown
- Consumer group hints (partition key)

### Phase 4 — Ecosystem
- Go SDK
- Python SDK
- Supabase edge function compatibility
- Optional Prometheus exporter
- Possibly a Supabase integration / extension
