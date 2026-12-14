import { db, type Job } from "./db";
//Finding the oldest pending job and marking it as running
const VISIBILITY_TIMEOUT_MS = 10000;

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
      SET status = 'RUNNING', attempts = attempts + 1, locked_until = ? WHERE id= ?`,
    [lockedUntil, job.id],
  );

  return {
    ...job,
    status: "RUNNING" as const,
    attempts: job.attempts + 1,
    locked_until: lockedUntil,
  };
});

// Background Sweeper
setInterval(() => {
  const now = Date.now();
  const stuckJobs = db
    .query<Job, [number]>(
      `SELECT * FROM jobs WHERE status = "PENDING" AND locked_until < ?`
    )
    .all(now);
  for (const job of stuckJobs) {
    if (job.attempts <= job.max_retries) {
      db.run(`UPDATE jobs SET status = "PENDING", locked_until = NULL attempts=? WHERE id=?`, [
        (job.attempts += 1),
        job.id,
      ]);

      console.log(`Retried failed task. Job ID: ${job.id}`);
    } else {
      db.run(`UPDATE jobs SET status = "DEAD", locked_until = NULL, last_error = "Worker timed out" WHERE id=?`, [job.id])
      console.log(`Trashed task that failed way too much. Job ID: ${job.id}`)
    }
  }
}, 3000);

const server = Bun.serve({
  port: 3000,
  async fetch(req) {
    console.log(req);
    const url = new URL(req.url);

    // Submitting a new job
    if (req.method === "POST" && url.pathname === "/jobs") {
      try {
        const body = (await req.json()) as { type?: string; payload?: unknown, max_retries: number, };

        if (!body.type || typeof body.type !== "string") {
          return Response.json(
            { error: "Missing required field: type" },
            { status: 400 },
          );
        }
         ``
        const id = crypto.randomUUID();
        const payload = JSON.stringify(body.payload ?? {});
        const now = Date.now();
        const max_retries = typeof body.max_retries === "number" ? body.max_retries : 3;

        // Inserting new job into DB
        db.run(
          `
                        INSERT INTO jobs (id, type, payload, status, max_retries, run_at, created_at) VALUES (?, ?, ?, 'PENDING', ?, ?, ?)
                        `,
          [id, body.type, payload, max_retries, now, now],
        );

        return Response.json(
          { id, type: body.type, status: "PENDING" },
          { status: 201 },
        );
      } catch (err) {
        console.log(err);
        return Response.json({ error: "Invalid JSON body" }, { status: 400 });
      }
    }

    if (req.method === "GET" && url.pathname === "/jobs") {
      const jobs = db
        .query<Job, []>("SELECT * FROM jobs ORDER BY created_at DESC")
        .all();

      return Response.json({ jobs });
    }
    // To make a worker claim the earliers unclaimed or pending job
    if (req.method === "POST" && url.pathname === "/jobs/claim") {
      const job = claimNextJob();
      if (!job) {
        return Response.json({ job: null }, { status: 200 });
      }
      return Response.json({ job }, { status: 200 });
    }

    // To mark a job as completed or failed
    const statusMatch = url.pathname.match(
      /^\/jobs\/([^/]+)\/(complete|fail)$/,
    );
    if (req.method === "POST" && statusMatch?.[1]) {
      const id = statusMatch[1];
      const status = statusMatch[2] === "complete" ? "COMPLETED" : "FAILED";
      const result = db.run(`UPDATE jobs SET status = ? WHERE id = ?`, [
        status,
        id,
      ]);
      if (result.changes === 0) {
        return Response.json({ error: "Job not found" }, { status: 404 });
      }
      return Response.json({ id, status });
    }

    return Response.json({ error: "Not Found" }, { status: 404 });
  },
});

console.log(`Broker running at http://localhost:${server.port}`);
