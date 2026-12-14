import { db, type Job } from "./db";

// Finding the oldest pending job and marking it as running
const VISIBILITY_TIMEOUT_MS = 10000;
const BASE_BACKOFF_MS = 1000;
const MAX_BACKOFF_MS = 30000;

function getBackoffMs(attempts: number): number {
  return Math.min(BASE_BACKOFF_MS * 2 ** Math.max(0, attempts - 1), MAX_BACKOFF_MS);
}

const claimNextJob = db.transaction(() => {
  const now = Date.now();
  const job = db
    .query<Job, [number]>(
      `SELECT * FROM jobs WHERE status = 'PENDING' AND run_at <= ? ORDER BY created_at ASC LIMIT 1`,
    )
    .get(now);
  if (!job) return null;

  const lockedUntil = now + VISIBILITY_TIMEOUT_MS;

  db.run(
    `UPDATE jobs
     SET status = 'RUNNING', attempts = attempts + 1, locked_until = ?
     WHERE id = ?`,
    [lockedUntil, job.id],
  );

  return {
    ...job,
    status: "RUNNING" as const,
    attempts: job.attempts + 1,
    locked_until: lockedUntil,
  };
});

const sweepStuckJobs = db.transaction(() => {
  const now = Date.now();
  const stuckJobs = db
    .query<Job, [number]>(
      `SELECT * FROM jobs WHERE status = 'RUNNING' AND locked_until < ?`,
    )
    .all(now);

  for (const job of stuckJobs) {
    if (job.attempts <= job.max_retries) {
      const nextRunAt = now + getBackoffMs(job.attempts);
      const result = db.run(
        `UPDATE jobs
         SET status = 'PENDING', locked_until = NULL, run_at = ?, last_error = 'Worker timed out'
         WHERE id = ? AND status = 'RUNNING' AND locked_until < ?`,
        [nextRunAt, job.id, now],
      );
      if (result.changes > 0) {
        console.log(`Re-queued timed-out job ${job.id} (attempt ${job.attempts}/${job.max_retries + 1})`);
      }
    } else {
      const result = db.run(
        `UPDATE jobs
         SET status = 'DEAD', locked_until = NULL, last_error = 'Worker timed out'
         WHERE id = ? AND status = 'RUNNING' AND locked_until < ?`,
        [job.id, now],
      );
      if (result.changes > 0) {
        console.log(`Marked timed-out job as DEAD. Job ID: ${job.id}`);
      }
    }
  }
});

type CompleteResult =
  | { kind: "ok"; id: string; status: "COMPLETED" }
  | { kind: "not_found" }
  | { kind: "conflict"; currentStatus: Job["status"] };

const completeJob = db.transaction((id: string, expectedAttempt?: number): CompleteResult => {
  const job = db.query<Job, [string]>(`SELECT * FROM jobs WHERE id = ?`).get(id);
  if (!job) return { kind: "not_found" };
  if (job.status !== "RUNNING") {
    return { kind: "conflict", currentStatus: job.status };
  }
  if (expectedAttempt !== undefined && job.attempts !== expectedAttempt) {
    return { kind: "conflict", currentStatus: job.status };
  }

  db.run(
    `UPDATE jobs
     SET status = 'COMPLETED', locked_until = NULL, last_error = NULL
     WHERE id = ? AND status = 'RUNNING'`,
    [id],
  );
  return { kind: "ok", id, status: "COMPLETED" };
});

type FailResult =
  | { kind: "ok"; id: string; status: "PENDING" | "DEAD"; attempts: number; last_error: string }
  | { kind: "not_found" }
  | { kind: "conflict"; currentStatus: Job["status"] };

const failJob = db.transaction((id: string, errorMessage: string, expectedAttempt?: number): FailResult => {
  const job = db.query<Job, [string]>(`SELECT * FROM jobs WHERE id = ?`).get(id);
  if (!job) return { kind: "not_found" };
  if (job.status !== "RUNNING") {
    return { kind: "conflict", currentStatus: job.status };
  }
  if (expectedAttempt !== undefined && job.attempts !== expectedAttempt) {
    return { kind: "conflict", currentStatus: job.status };
  }

  if (job.attempts <= job.max_retries) {
    const nextRunAt = Date.now() + getBackoffMs(job.attempts);
    db.run(
      `UPDATE jobs
       SET status = 'PENDING', locked_until = NULL, run_at = ?, last_error = ?
       WHERE id = ? AND status = 'RUNNING'`,
      [nextRunAt, errorMessage, id],
    );
    return { kind: "ok", id, status: "PENDING", attempts: job.attempts, last_error: errorMessage };
  }

  db.run(
    `UPDATE jobs
     SET status = 'DEAD', locked_until = NULL, last_error = ?
     WHERE id = ? AND status = 'RUNNING'`,
    [errorMessage, id],
  );
  return { kind: "ok", id, status: "DEAD", attempts: job.attempts, last_error: errorMessage };
});

async function parseOptionalJson(req: Request): Promise<Record<string, unknown>> {
  const text = await req.text();
  if (!text.trim()) return {};
  const parsed: unknown = JSON.parse(text);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("Expected JSON object");
  }
  return parsed as Record<string, unknown>;
}

// Background Sweeper
setInterval(() => {
  try {
    sweepStuckJobs();
  } catch (err) {
    console.error("Sweeper error:", err);
  }
}, 3000);

const server = Bun.serve({
  port: 3000,
  async fetch(req) {
    const url = new URL(req.url);

    // Submitting a new job
    if (req.method === "POST" && url.pathname === "/jobs") {
      let body: Record<string, unknown>;
      try {
        const parsed: unknown = await req.json();
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
          return Response.json({ error: "Invalid JSON body" }, { status: 400 });
        }
        body = parsed as Record<string, unknown>;
      } catch {
        return Response.json({ error: "Invalid JSON body" }, { status: 400 });
      }

      if (!body.type || typeof body.type !== "string") {
        return Response.json(
          { error: "Missing required field: type" },
          { status: 400 },
        );
      }

      let maxRetries = 3;
      if (body.max_retries !== undefined) {
        if (
          typeof body.max_retries !== "number" ||
          !Number.isInteger(body.max_retries) ||
          body.max_retries < 0
        ) {
          return Response.json(
            { error: "Invalid field: max_retries must be a non-negative integer" },
            { status: 400 },
          );
        }
        maxRetries = body.max_retries;
      }

      const id = crypto.randomUUID();
      const payload = JSON.stringify(body.payload ?? {});
      const now = Date.now();

      try {
        db.run(
          `INSERT INTO jobs (id, type, payload, status, max_retries, run_at, created_at)
           VALUES (?, ?, ?, 'PENDING', ?, ?, ?)`,
          [id, body.type, payload, maxRetries, now, now],
        );

        return Response.json(
          { id, type: body.type, status: "PENDING", max_retries: maxRetries },
          { status: 201 },
        );
      } catch (err) {
        console.error("Failed to insert job:", err);
        return Response.json({ error: "Internal server error" }, { status: 500 });
      }
    }

    if (req.method === "GET" && url.pathname === "/jobs") {
      const jobs = db
        .query<Job, []>("SELECT * FROM jobs ORDER BY created_at DESC")
        .all();

      return Response.json({ jobs });
    }

    // Claim the earliest pending job whose run_at has passed
    if (req.method === "POST" && url.pathname === "/jobs/claim") {
      const job = claimNextJob();
      if (!job) {
        return Response.json({ job: null }, { status: 200 });
      }
      return Response.json({ job }, { status: 200 });
    }

    // Mark a job as completed or failed
    const statusMatch = url.pathname.match(
      /^\/jobs\/([^/]+)\/(complete|fail)$/,
    );
    if (req.method === "POST" && statusMatch?.[1]) {
      const id = statusMatch[1];
      const action = statusMatch[2];

      let body: Record<string, unknown>;
      try {
        body = await parseOptionalJson(req);
      } catch {
        return Response.json({ error: "Invalid JSON body" }, { status: 400 });
      }

      const expectedAttempt =
        typeof body.attempts === "number" && Number.isInteger(body.attempts)
          ? body.attempts
          : undefined;

      if (action === "complete") {
        const result = completeJob(id, expectedAttempt);
        if (result.kind === "not_found") {
          return Response.json({ error: "Job not found" }, { status: 404 });
        }
        if (result.kind === "conflict") {
          return Response.json(
            { error: "Job is no longer running or attempt is stale", status: result.currentStatus },
            { status: 409 },
          );
        }
        return Response.json({ id: result.id, status: result.status });
      }

      const errorMessage =
        typeof body.error === "string" && body.error.trim().length > 0
          ? body.error
          : "Job failed";

      const result = failJob(id, errorMessage, expectedAttempt);
      if (result.kind === "not_found") {
        return Response.json({ error: "Job not found" }, { status: 404 });
      }
      if (result.kind === "conflict") {
        return Response.json(
          { error: "Job is no longer running or attempt is stale", status: result.currentStatus },
          { status: 409 },
        );
      }
      return Response.json({
        id: result.id,
        status: result.status,
        attempts: result.attempts,
        last_error: result.last_error,
      });
    }

    return Response.json({ error: "Not Found" }, { status: 404 });
  },
});

console.log(`Broker running at http://localhost:${server.port}`);
