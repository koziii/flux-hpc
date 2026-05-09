// src/db.js
// Flux HPC — SQLite persistence layer
//
// Uses better-sqlite3 (synchronous API) because all DB operations are fast
// local reads/writes — no need for async overhead here.
//
// Usage:
//   import { db } from './db.js';
//   db.createPipelineRun(id);
//   db.updateJobStatus(jobId, 'COMPLETED', output);

import Database from 'better-sqlite3';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';
import { mkdirSync } from 'fs';

const __dirname = dirname(fileURLToPath(import.meta.url));
const DATA_DIR  = join(__dirname, '../data');
const DB_PATH   = join(DATA_DIR, 'flux.db');

// Ensure data/ exists (won't throw if it already does)
mkdirSync(DATA_DIR, { recursive: true });

const _db = new Database(DB_PATH);

// Enable WAL mode — better performance and crash safety
_db.pragma('journal_mode = WAL');
_db.pragma('foreign_keys = ON');

initSchema();

// ── Schema ────────────────────────────────────────────────────────────────────

function initSchema() {
  _db.exec(`
    CREATE TABLE IF NOT EXISTS pipeline_runs (
      id          TEXT    PRIMARY KEY,
      status      TEXT    NOT NULL,
      created_at  INTEGER NOT NULL,
      updated_at  INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS jobs (
      id              TEXT    PRIMARY KEY,
      pipeline_run_id TEXT    NOT NULL,
      step_name       TEXT    NOT NULL,
      status          TEXT    NOT NULL,
      script_path     TEXT,
      output          TEXT,
      submitted_at    INTEGER,
      finished_at     INTEGER,
      FOREIGN KEY (pipeline_run_id) REFERENCES pipeline_runs(id)
    );
  `);
}

// ── Pipeline runs ─────────────────────────────────────────────────────────────

/**
 * Create a new pipeline run record.
 * @param {string} id - UUID for this run
 */
function createPipelineRun(id) {
  const now = Date.now();
  _db.prepare(`
    INSERT INTO pipeline_runs (id, status, created_at, updated_at)
    VALUES (?, 'PENDING', ?, ?)
  `).run(id, now, now);
}

/**
 * Update the status of a pipeline run.
 * @param {string} id
 * @param {'PENDING'|'RUNNING'|'COMPLETED'|'FAILED'} status
 */
function updatePipelineRunStatus(id, status) {
  _db.prepare(`
    UPDATE pipeline_runs SET status = ?, updated_at = ? WHERE id = ?
  `).run(status, Date.now(), id);
}

/**
 * Fetch a pipeline run by ID.
 * @param {string} id
 * @returns {object|undefined}
 */
function getPipelineRun(id) {
  return _db.prepare('SELECT * FROM pipeline_runs WHERE id = ?').get(id);
}

/**
 * Fetch all jobs belonging to a pipeline run.
 * @param {string} pipelineRunId
 * @returns {object[]}
 */
function getJobsForRun(pipelineRunId) {
  return _db.prepare('SELECT * FROM jobs WHERE pipeline_run_id = ?').all(pipelineRunId);
}

// ── Jobs ──────────────────────────────────────────────────────────────────────

/**
 * Record a job immediately after sbatch succeeds.
 * @param {object} params
 * @param {string} params.id              - SLURM job ID
 * @param {string} params.pipelineRunId
 * @param {string} params.stepName
 * @param {string} params.scriptPath      - Remote path the script was written to
 */
function createJob({ id, pipelineRunId, stepName, scriptPath }) {
  _db.prepare(`
    INSERT INTO jobs (id, pipeline_run_id, step_name, status, script_path, submitted_at)
    VALUES (?, ?, ?, 'RUNNING', ?, ?)
  `).run(id, pipelineRunId, stepName, scriptPath, Date.now());
}

/**
 * Update a job's status. Call this each time the poller sees a new state,
 * and again when the terminal state is reached (sets finished_at + output).
 *
 * @param {string} jobId
 * @param {string} status
 * @param {object} [extras]
 * @param {string} [extras.output]  - Captured stdout (set on terminal state)
 */
function updateJobStatus(jobId, status, extras = {}) {
  const terminal = ['COMPLETED', 'FAILED', 'CANCELLED', 'TIMEOUT'].includes(status);

  _db.prepare(`
    UPDATE jobs
    SET status      = ?,
        output      = COALESCE(?, output),
        finished_at = COALESCE(?, finished_at)
    WHERE id = ?
  `).run(
    status,
    extras.output ?? null,
    terminal ? Date.now() : null,
    jobId,
  );
}

/**
 * Fetch a single job by SLURM job ID.
 * @param {string} jobId
 * @returns {object|undefined}
 */
function getJob(jobId) {
  return _db.prepare('SELECT * FROM jobs WHERE id = ?').get(jobId);
}

/**
 * Returns all jobs that were left in a non-terminal state —
 * useful on startup to detect and recover from a crashed process.
 * @returns {object[]}
 */
function getIncompleteJobs() {
  return _db.prepare(`
    SELECT * FROM jobs
    WHERE status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'TIMEOUT')
  `).all();
}

// ── Exports ───────────────────────────────────────────────────────────────────

export const db = {
  // Pipeline runs
  createPipelineRun,
  updatePipelineRunStatus,
  getPipelineRun,
  getJobsForRun,

  // Jobs
  createJob,
  updateJobStatus,
  getJob,
  getIncompleteJobs,

  // Expose raw DB for advanced queries in tests
  _raw: _db,
};
