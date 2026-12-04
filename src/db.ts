import {Database} from "bun:sqlite"

// Creating the local database
export const db = new Database("queue.db", {create: true})

// Enabling WAL Mode (Write-Ahead Logging)
db.run("PRAGMA journal_mode = WAL;")

// Create the jobs table if it doesn't exist

db.run(`
    CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    type TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    created_at TEXT NOT NULL
    )
    `);

// Defining Database type
export interface Job {
    id: string;
    type: string;
    payload: string;
    status: "PENDING" | "RUNNING" | "COMPLETED" | "FAILED";
    created_at: string;
}