/*
 * Runner: verifies the dataset, seeds changes targets, spawns one fresh worker process per sample
 * in ABBA order, and writes samples.jsonl, summary.json, and summary.md.
 * No @itwin imports: the runner must never load either transformer.
 */
import { spawnSync } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { parseArgs } from "node:util";
import { datasetContentHash, DatasetManifest, verifyDataset } from "../../shared/dataset";
import {
  Workload,
  workloadDescriptions,
  workloads as allWorkloads,
  WorkerRequest,
  WorkerResult,
} from "../../shared/protocol";
import { summarize, renderMarkdown, RunInfo } from "./stats";

const rootDir = path.resolve(__dirname, "../../../..");
const knownArms = ["v1", "v2"] as const;
type ArmName = (typeof knownArms)[number];

interface Arm {
  readonly name: ArmName;
  readonly label: string;
  readonly main: string;
  /** Experimental patches (`v2+patch-a+patch-b`), passed to the worker as BENCH_PATCH. */
  readonly patches: readonly string[];
}

function parseArms(value: string): [Arm, Arm] {
  const specs = value.split(",").map((s) => s.trim());
  if (specs.length !== 2) throw new Error("--arms needs exactly two arms, e.g. v1,v2 or v2,v2 or v2,v2+sync-code-lookup");
  const same = specs[0] === specs[1];
  const arms = specs.map((spec, i): Arm => {
    const [name, ...patches] = spec.split("+");
    if (!knownArms.includes(name as ArmName)) throw new Error(`Unknown arm ${name}`);
    // v1 is bundled as CommonJS and v2 as ESM (2.x is ESM-only).
    const main = ["main.cjs", "main.mjs"]
      .map((file) => path.join(rootDir, "arms", name, "dist", file))
      .find((file) => fs.existsSync(file));
    if (!main) throw new Error(`arms/${name}/dist/main.(c|m)js not found; run npm run build`);
    return { name: name as ArmName, label: same ? `${spec}#${"ab"[i]}` : spec, main, patches };
  });
  return [arms[0], arms[1]];
}

function timestamp(): string {
  return new Date().toISOString().replace(/[:.]/g, "-");
}

async function main() {
  const { values } = parseArgs({
    options: {
      dataset: { type: "string" },
      workloads: { type: "string", default: allWorkloads.join(",") },
      arms: { type: "string", default: "v1,v2" },
      samples: { type: "string", default: "10" },
      warmup: { type: "string", default: "1" },
      out: { type: "string" },
      keep: { type: "boolean", default: false },
      "bootstrap-seed": { type: "string", default: "12345" },
      "node-arg": { type: "string", multiple: true, default: [] },
    },
  });
  if (!values.dataset) throw new Error("--dataset is required");
  const datasetDir = path.resolve(values.dataset);
  const workloads = values.workloads.split(",").map((w) => w.trim()) as Workload[];
  for (const w of workloads)
    if (!allWorkloads.includes(w)) throw new Error(`Unknown workload ${w}`);
  const arms = parseArms(values.arms);
  const samples = Number(values.samples);
  const warmup = Number(values.warmup);
  if (!(samples >= 2) || !(warmup >= 0)) throw new Error("--samples must be >= 2 and --warmup >= 0");
  const outDir = path.resolve(values.out ?? path.join(rootDir, "results", timestamp()));
  fs.mkdirSync(outDir, { recursive: true });
  const workRoot = path.join(outDir, "work");
  const logDir = path.join(outDir, "logs");
  fs.mkdirSync(logDir, { recursive: true });
  const nodeArgs = ["--expose-gc", ...values["node-arg"]];

  console.log(`Verifying dataset ${datasetDir}`);
  const manifest: DatasetManifest = await verifyDataset(datasetDir);
  const datasetHash = datasetContentHash(manifest);

  const samplesFile = path.join(outDir, "samples.jsonl");
  fs.writeFileSync(samplesFile, "");
  const results: WorkerResult[] = [];
  let counter = 0;

  const runWorker = (arm: Arm, kind: WorkerRequest["kind"], workload: Workload, sample: number, measured: boolean, seedTargetFile?: string): WorkerResult => {
    const id = `${String(++counter).padStart(4, "0")}-${arm.label.replace("#", "_")}-${workload}-${kind}${measured ? `-${sample}` : "-warmup"}`;
    const workDir = path.join(workRoot, id);
    fs.mkdirSync(workDir, { recursive: true });
    const request: WorkerRequest = {
      kind,
      armLabel: arm.label,
      datasetDir,
      workload,
      workDir,
      seedTargetFile,
      sample,
      measured,
      resultFile: path.join(workDir, "result.json"),
    };
    const requestFile = path.join(workDir, "request.json");
    fs.writeFileSync(requestFile, JSON.stringify(request, undefined, 2));
    const child = spawnSync(process.execPath, [...nodeArgs, arm.main, requestFile], {
      cwd: path.dirname(arm.main),
      encoding: "utf8",
      maxBuffer: 256 * 1024 * 1024,
      env: { ...process.env, BENCH_PATCH: arm.patches.join(",") },
    });
    const log = `${child.stdout ?? ""}${child.stderr ?? ""}`;
    if (log.trim()) fs.writeFileSync(path.join(logDir, `${id}.log`), log);
    if (child.status !== 0 || !fs.existsSync(request.resultFile))
      throw new Error(`Worker ${id} failed (exit ${child.status}${child.signal ? `, ${child.signal}` : ""}):\n${log}`);
    const result = JSON.parse(fs.readFileSync(request.resultFile, "utf8")) as WorkerResult;
    if (!values.keep) fs.rmSync(workDir, { recursive: true, force: true });
    const phases = result.phases.map((p) => `${p.name}=${p.wallMs.toFixed(0)}`).join(" ");
    console.log(`  ${id.padEnd(40)} ${result.totalWallMs.toFixed(0).padStart(8)} ms  (${phases})`);
    return result;
  };

  const seeds = new Map<ArmName, string>();
  if (workloads.includes("changes")) {
    console.log("Seeding changes targets (full transform with provenance at base; not measured)");
    for (const arm of arms) {
      if (seeds.has(arm.name)) continue;
      const seedFile = path.join(outDir, "seeds", `${arm.name}.bim`);
      runWorker(arm, "seed", "changes", 0, false, seedFile);
      seeds.set(arm.name, seedFile);
    }
  }

  const startedAt = new Date().toISOString();
  for (const workload of workloads) {
    console.log(`\n${workload}: ${workloadDescriptions[workload]}`);
    const seedFor = (arm: Arm) => (workload === "changes" ? seeds.get(arm.name) : undefined);
    for (let i = 0; i < warmup; ++i)
      for (const arm of i % 2 === 0 ? arms : [...arms].reverse())
        runWorker(arm, "sample", workload, i, false, seedFor(arm));
    // ABBA: A B, B A, A B, ... so drift and order effects hit both arms equally.
    for (let i = 0; i < samples; ++i) {
      for (const arm of i % 2 === 0 ? arms : [...arms].reverse()) {
        const result = runWorker(arm, "sample", workload, i, true, seedFor(arm));
        results.push(result);
        fs.appendFileSync(samplesFile, `${JSON.stringify(result)}\n`);
      }
    }
  }
  if (!values.keep) fs.rmSync(workRoot, { recursive: true, force: true });

  const info: RunInfo = {
    startedAt,
    finishedAt: new Date().toISOString(),
    arms: arms.map((a) => a.label),
    samplesPerArm: samples,
    warmupPerArm: warmup,
    nodeArgs,
    bootstrapSeed: Number(values["bootstrap-seed"]),
    dataset: {
      name: manifest.name,
      description: manifest.description,
      origin: manifest.origin,
      contentHash: datasetHash,
      base: manifest.base.changeset,
      head: manifest.head.changeset,
      changesets: manifest.changesets.length,
      bytes: Object.values(manifest.files).reduce((sum, f) => sum + f.bytes, 0),
    },
    environment: {
      platform: `${os.platform()} ${os.release()} ${os.arch()}`,
      cpu: os.cpus()[0]?.model.trim() ?? "unknown",
      logicalCpus: os.cpus().length,
      totalMemGiB: +(os.totalmem() / 2 ** 30).toFixed(1),
      node: process.version,
      hostname: os.hostname(),
    },
  };
  const summary = summarize(info, workloads, results);
  fs.writeFileSync(path.join(outDir, "summary.json"), `${JSON.stringify(summary, undefined, 2)}\n`);
  const markdown = renderMarkdown(summary);
  fs.writeFileSync(path.join(outDir, "summary.md"), markdown);
  console.log(`\n${markdown}`);
  console.log(`Results written to ${outDir}`);
}

main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
});
