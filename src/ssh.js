// src/ssh.js
// Reusable SSH module for Flux HPC
// Wraps the ssh2 library with a promise-based interface.

import { Client } from 'ssh2';

/**
 * Creates a persistent SSH connection to a remote host.
 *
 * @param {object} config
 * @param {string} config.host
 * @param {number} [config.port=22]
 * @param {string} config.username
 * @param {string} [config.password]
 * @param {string|Buffer} [config.privateKey]  - contents of private key file
 * @returns {Promise<SSHConnection>}
 */
function connect(config) {
  return new Promise((resolve, reject) => {
    const client = new Client();

    client
      .on("ready", () => {
        resolve(new SSHConnection(client));
      })
      .on("error", (err) => {
        reject(err);
      })
      .connect({
        host: config.host,
        port: config.port ?? 22,
        username: config.username,
        password: config.password,
        privateKey: config.privateKey,
        // Prevent hanging forever on unresponsive hosts
        readyTimeout: 10_000,
      });
  });
}

class SSHConnection {
  constructor(client) {
    this._client = client;
  }

  /**
   * Runs a shell command on the remote host.
   *
   * @param {string} command
   * @returns {Promise<{ stdout: string, stderr: string, code: number }>}
   */
  runCommand(command) {
    return new Promise((resolve, reject) => {
      this._client.exec(command, (err, stream) => {
        if (err) return reject(err);

        let stdout = "";
        let stderr = "";

        stream
          .on("close", (code) => {
            resolve({ stdout: stdout.trim(), stderr: stderr.trim(), code });
          })
          .on("data", (data) => {
            stdout += data;
          })
          .stderr.on("data", (data) => {
            stderr += data;
          });
      });
    });
  }

  /**
   * Uploads a string as a remote file using cat + heredoc.
   * Handy for writing job scripts to the cluster without an SFTP layer.
   *
   * @param {string} remotePath  - absolute path on the remote host
   * @param {string} content     - file contents
   * @returns {Promise<void>}
   */
  async writeFile(remotePath, content) {
    // Escape single quotes in content so the heredoc stays intact
    const escaped = content.replace(/'/g, `'\\''`);
    const cmd = `cat > '${remotePath}' << 'FLUX_EOF'\n${escaped}\nFLUX_EOF`;
    const { code, stderr } = await this.runCommand(cmd);
    if (code !== 0) {
      throw new Error(`writeFile failed (exit ${code}): ${stderr}`);
    }
  }

  /**
   * Closes the underlying SSH connection.
   */
  close() {
    this._client.end();
  }
}

export { connect };
