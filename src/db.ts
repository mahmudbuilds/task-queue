import { Database } from "bun:sqlite";

// Creating the local database
export const db = new Database("queue.db", { create: true });

// Enabling WAL Mode (Write-Ahead Logging) and busy timeout
db.run("PRAGMA journal_mode = WAL;");
db.run("PRAGMA busy_timeout = 5000;");

// Create the jobs table if it doesn't exist
db.run(`
    CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    type TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 0,
    run_at INTEGER NOT NULL,
    locked_until INTEGER,
    last_error TEXT,
    created_at INTEGER NOT NULL
    )
`);

db.run(`CREATE INDEX IF NOT EXISTS idx_jobs_pending ON jobs (status, run_at, created_at);`);
db.run(`CREATE INDEX IF NOT EXISTS idx_jobs_locked ON jobs (status, locked_until);`);

// Defining Database type
export interface Job {
  id: string;
  type: string;
  payload: string;
  status: "PENDING" | "RUNNING" | "COMPLETED" | "FAILED" | "DEAD";
  attempts: number;
  max_retries: number;
  run_at: number;
  locked_until: number | null;
  last_error: string | null;
  created_at: number;
}
