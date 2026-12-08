import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const repo = fileURLToPath(new URL("../", import.meta.url));
const dir = mkdtempSync(join(tmpdir(), "lightq-pack-"));
const npm = process.env.npm_execpath;
const run = (args, cwd = dir) => execFileSync(process.execPath, args, { cwd, encoding: "utf8" });
const setup = (args, cwd) => run([npm, ...args], cwd);
try {
  const packed = setup(["pack", "--ignore-scripts", "--json", "--pack-destination", dir], repo);
  const [{ filename }] = JSON.parse(packed);
  writeFileSync(join(dir, "package.json"), '{"private":true}');
  setup(["install", "--no-audit", "--no-fund", "--ignore-scripts", "--offline",
    "--no-save", join(dir, filename)], dir);
  const test = `
    async function main() {
      const q = new Queue();
      const seen = [];
      q.process(async (job) => {
        if (q.active !== 1) throw Error("not serial");
        seen.push(job.data);
      });
      q.add("one");
      q.add("two");
      await q.close();
      if (seen.join(",") !== "one,two") throw Error("unexpected order");
      try { q.add("late"); } catch (error) {
        if (error instanceof QueueClosedError) return;
        throw error;
      }
      throw Error("queue accepted work after close");
    }
    main().catch((error) => { console.error(error); process.exitCode = 1; });
  `;
  for (const [extension, header] of [
    ["mjs", 'import { Queue, QueueClosedError } from "lightq-node";'],
    ["cjs", 'const { Queue, QueueClosedError } = require("lightq-node");'],
  ]) {
    const script = `client.${extension}`;
    writeFileSync(join(dir, script), header + test);
    run([script]);
  }

  const useTypes = `
    const q = new Queue<{ id: number }, number>();
    const options: CloseOptions = { abort: true };
    q.process(job => job.data.id);
    q.on("completed", (_job, result) => { const n: number = result; return n; });
    void q.close(options);
  `;
  for (const [extension, header] of [
    ["mts", 'import { Queue, type CloseOptions } from "lightq-node";'],
    ["cts", 'import lib = require("lightq-node");\nconst { Queue } = lib;\ntype CloseOptions = lib.CloseOptions;'],
  ]) {
    writeFileSync(join(dir, `consumer.${extension}`), header + useTypes);
  }
  run([resolve(repo, "node_modules/typescript/bin/tsc"), "--strict", "--noEmit",
    "--target", "ES2022", "--module", "NodeNext", "--typeRoots",
    resolve(repo, "node_modules/@types"), "consumer.mts", "consumer.cts"]);
  console.log("Packed npm tarball works with ESM, CommonJS, and both TypeScript entry points.");
} finally {
  rmSync(dir, { recursive: true, force: true });
}
