-- schema.sql
-- Flux HPC database schema
-- Run automatically at startup via db.js — keep this in sync with initSchema()

CREATE TABLE IF NOT EXISTS pipeline_runs (
  id          TEXT    PRIMARY KEY,  -- UUID (crypto.randomUUID())
  status      TEXT    NOT NULL,     -- PENDING | RUNNING | COMPLETED | FAILED
  created_at  INTEGER NOT NULL,     -- Unix ms
  updated_at  INTEGER NOT NULL      -- Unix ms
);

CREATE TABLE IF NOT EXISTS jobs (
  id              TEXT    PRIMARY KEY,   -- SLURM job ID (from sbatch output)
  pipeline_run_id TEXT    NOT NULL,      -- FK → pipeline_runs.id
  step_name       TEXT    NOT NULL,      -- PipelineStep.name
  status          TEXT    NOT NULL,      -- PENDING | RUNNING | COMPLETED | FAILED | CANCELLED | TIMEOUT
  script_path     TEXT,                  -- Remote path the script was written to
  output          TEXT,                  -- Stdout captured after job finishes
  submitted_at    INTEGER,               -- Unix ms — set when sbatch succeeds
  finished_at     INTEGER,               -- Unix ms — set when terminal state reached
  FOREIGN KEY (pipeline_run_id) REFERENCES pipeline_runs(id)
);
