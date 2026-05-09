// src/server.js
// Flux HPC — entrypoint
//
// Startup order:
//   1. Connect SSH
//   2. Recover any in-flight jobs from before the last crash
//   3. Start HTTP server

import { readFileSync } from 'fs';
import { connect } from './ssh.js';
import { createApp } from './api.js';
import { JobRunner } from './job-runner.js';
import { recoverInFlightJobs } from './recovery.js';

const ssh = await connect({
  host:       process.env.SSH_HOST,
  port:       Number(process.env.SSH_PORT ?? 22),
  username:   process.env.SSH_USER,
  privateKey: readFileSync(process.env.SSH_KEY_PATH),
});

const runnerOpts = {
  sbatch:         process.env.SBATCH_CMD ?? 'sbatch',
  squeue:         process.env.SQUEUE_CMD ?? 'squeue',
  pollIntervalMs: Number(process.env.POLL_INTERVAL_MS ?? 3_000),
};

// Recovery needs the same runner the API will use
const runner = new JobRunner(ssh, runnerOpts);

// Reattach pollers before accepting traffic — non-blocking, returns immediately
await recoverInFlightJobs(runner);

const app = createApp(ssh, runnerOpts);
const port = Number(process.env.PORT ?? 3000);
app.listen(port, () => console.log(`Flux HPC API listening on :${port}`));
