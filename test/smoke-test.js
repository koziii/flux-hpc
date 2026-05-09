// test/smoke-test.js
// Verifies that ssh.js + fake-sbatch work end-to-end.
// Run with: node test/smoke-test.js
//
// Prerequisites:
//   1. WSL2 is running with OpenSSH server active
//   2. fake-sbatch and fake-squeue are installed in ~/bin/ on WSL2
//      cp bin/fake-sbatch bin/fake-squeue ~/bin/ && chmod +x ~/bin/fake-sbatch ~/bin/fake-squeue
//   3. ~/bin is on the remote PATH (add to ~/.bashrc: export PATH="$HOME/bin:$PATH")
//   4. Update SSH_CONFIG below to match your setup

import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import { connect } from "./ssh.js";
import { readFileSync } from 'fs';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const SSH_CONFIG = {
  host: '172.31.40.182',       // ← your WSL2 IP from Step 3
  port: 22,
  username: 'hello', // ← your WSL2 username
  privateKey: readFileSync('//wsl$/Ubuntu/home/hello/.ssh/FluxHPC_key')
};

async function runSmokeTest() {
  console.log("🔌 Connecting to WSL2...");
  const ssh = await connect(SSH_CONFIG);
  console.log("✅ Connected.\n");

  // ── Test 1: Basic command ──
  console.log("── Test 1: echo ──");
  const echo = await ssh.runCommand("echo 'Hello from WSL2'");
  console.log("stdout:", echo.stdout);
  console.log("exit code:", echo.code);
  console.assert(echo.stdout === "Hello from WSL2", "echo failed");

  // ── Test 2: Write a job script ──
  console.log("\n── Test 2: Write job script ──");
  const jobScript = `#!/bin/bash
#SBATCH --job-name=flux-smoke-test
#SBATCH --ntasks=1
#SBATCH --time=00:01:00

echo "Job started at $(date)"
sleep 1
echo "Job finished at $(date)"
`;
  await ssh.writeFile("/tmp/flux-test-job.sh", jobScript);
  const checkScript = await ssh.runCommand("cat /tmp/flux-test-job.sh");
  console.log("Script on remote:\n", checkScript.stdout);

  // ── Test 3: Submit via fake-sbatch ──
  console.log("\n── Test 3: Submit job ──");
  const submit = await ssh.runCommand("bash ~/bin/fake-sbatch --job-name=smoke-test /tmp/flux-test-job.sh");
  console.log("sbatch output:", submit.stdout);
  console.assert(submit.stdout.startsWith("Submitted batch job"), "sbatch output unexpected");

  const jobId = submit.stdout.split(" ").pop();
  console.log("Job ID:", jobId);

  // ── Test 4: Poll status ──
  console.log("\n── Test 4: Poll status ──");
  for (let i = 0; i < 5; i++) {
    await sleep(800);
    const status = await ssh.runCommand(`bash ~/bin/fake-squeue --job ${jobId}`);
    console.log(`  [poll ${i + 1}] status: ${status.stdout}`);
    if (status.stdout === "COMPLETED" || status.stdout === "FAILED") break;
  }

  // ── Test 5: Read job output ──
  console.log("\n── Test 5: Job output ──");
  const output = await ssh.runCommand(`cat ~/flux-jobs/${jobId}.out`);
  console.log("Job output:\n", output.stdout);

  ssh.close();
  console.log("\n✅ Smoke test complete.");
}

function sleep(ms) {
  return new Promise((res) => setTimeout(res, ms));
}

runSmokeTest().catch((err) => {
  console.error("❌ Smoke test failed:", err.message);
  process.exit(1);
});
