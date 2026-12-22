"use strict";
const { spawn } = require("node:child_process");
const path = require("node:path");
const fs = require("node:fs");
const LIMIT = 2 * 1024 * 1024;

class Client {
  constructor(python, server, failed) {
    if (
      !path.isAbsolute(python) ||
      !fs.statSync(python).isFile() ||
      !fs.statSync(server).isFile()
    )
      throw Error("Python or server missing");
    this.pending = new Map();
    this.seq = 0;
    this.input = Buffer.alloc(0);
    this.process = spawn(python, ["-I", "-S", "-B", server], {
      cwd: path.dirname(server),
      shell: false,
      windowsHide: true,
      env:
        process.platform === "win32"
          ? { SystemRoot: process.env.SystemRoot }
          : {},
      stdio: ["pipe", "pipe", "ignore"],
    });
    const lost = () => {
      if (!this.closed) {
        this.close();
        failed();
      }
    };
    this.process.once("error", lost).once("exit", lost);
    this.process.stdin.on("error", lost);
    this.process.stdout.on("data", (part) => {
      try {
        this.input = Buffer.concat([this.input, part]);
        while (this.input.length) {
          const split = this.input.indexOf("\r\n\r\n");
          if (split < 0 && this.input.length <= 80) return;
          const match = /^Content-Length: (\d+)$/.exec(
            this.input.subarray(0, split).toString(),
          );
          if (!match || split < 0 || +match[1] > LIMIT) return lost();
          const end = split + 4 + Number(match[1]);
          if (this.input.length < end) return;
          const msg = JSON.parse(this.input.subarray(split + 4, end));
          this.input = this.input.subarray(end);
          const waiter = this.pending.get(msg.id);
          if (!waiter || msg.jsonrpc !== "2.0") return lost();
          this.pending.delete(msg.id);
          clearTimeout(waiter.timer);
          if (msg.error)
            waiter.reject(
              Error(msg.error.code === -32800 ? "cancelled" : "Invalid input"),
            );
          else waiter.resolve(msg.result);
        }
      } catch {
        lost();
      }
    });
    this.lost = lost;
  }
  write(msg) {
    const body = Buffer.from(JSON.stringify({ jsonrpc: "2.0", ...msg }));
    if (body.length > LIMIT || this.closed) throw Error("Server unavailable");
    this.process.stdin.write(
      Buffer.concat([
        Buffer.from("Content-Length: " + body.length + "\r\n\r\n"),
        body,
      ]),
    );
  }
  request(method, params) {
    if (this.pending.size >= 4) {
      this.lost();
      throw Error("Busy");
    }
    const id = ++this.seq;
    const promise = new Promise((resolve, reject) => {
      this.write({ id, method, params });
      this.pending.set(id, {
        resolve,
        reject,
        timer: setTimeout(this.lost, 10000),
      });
    });
    return { id, promise };
  }
  async init() {
    const r = await this.request("initialize", { protocol: 1 }).promise;
    if (r.protocol !== 1 || r.schema !== 1 || r.encoding !== "utf-16") {
      this.close();
      throw Error("Protocol mismatch");
    }
  }
  cancel(id) {
    if (this.pending.has(id))
      this.write({ method: "$/cancelRequest", params: { id } });
  }
  close() {
    this.closed = true;
    for (const p of this.pending.values()) {
      clearTimeout(p.timer);
      p.reject(Error("Stopped"));
    }
    this.pending.clear();
    this.process.kill();
  }
}
module.exports = { Client };
