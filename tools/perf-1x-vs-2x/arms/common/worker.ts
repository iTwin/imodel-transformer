/*
 * One worker process runs exactly one sample (or seed) for one arm, then exits.
 * Usage: node arms/<arm>/dist/main.(c|m)js <request.json>
 */
import * as fs from "node:fs";
import { createRequire } from "node:module";
import * as path from "node:path";
import { performance } from "node:perf_hooks";
import { BriefcaseDb, BriefcaseManager, IModelHost, StandaloneDb } from "@itwin/core-backend";
import { Logger, LogLevel, OpenMode } from "@itwin/core-bentley";
import { readDatasetManifest } from "../../shared/dataset";
import type { PhaseTiming, WorkerRequest, WorkerResult } from "../../shared/protocol";
import type { ArmAdapter, WorkloadHandle } from "./adapter";
import { computeDigest } from "./digest";
import { createLocalHubAccess, precacheChangesets } from "./localHubAccess";

function packageInfo(name: string): { dir: string; version: string } {
  // Resolve from the arm bundle so each arm reports its own install; works in both the CJS and ESM bundles.
  let dir = path.dirname(createRequire(path.resolve(process.argv[1])).resolve(name));
  for (;;) {
    const candidate = path.join(dir, "package.json");
    if (fs.existsSync(candidate)) {
      const json = JSON.parse(fs.readFileSync(candidate, "utf8")) as { name?: string; version: string };
      if (json.name === name) return { dir, version: json.version };
    }
    const parent = path.dirname(dir);
    if (parent === dir) throw new Error(`Cannot find package.json for ${name}`);
    dir = parent;
  }
}

function collectGarbage(): void {
  (globalThis as { gc?: () => void }).gc?.();
}

async function runPhases(handle: WorkloadHandle): Promise<PhaseTiming[]> {
  const timings: PhaseTiming[] = [];
  for (const phase of handle.phases) {
    collectGarbage();
    const cpuStart = process.cpuUsage();
    const wallStart = performance.now();
    await phase.run();
    const wallMs = performance.now() - wallStart;
    const cpu = process.cpuUsage(cpuStart);
    timings.push({
      name: phase.name,
      wallMs,
      cpuUserMs: cpu.user / 1000,
      cpuSystemMs: cpu.system / 1000,
    });
  }
  return timings;
}

export async function runWorker(adapter: ArmAdapter): Promise<void> {
  const requestFile = process.argv[2];
  if (!requestFile) throw new Error("usage: main.js <request.json>");
  const request = JSON.parse(fs.readFileSync(requestFile, "utf8")) as WorkerRequest;
  const manifest = readDatasetManifest(request.datasetDir);
  const startedAt = new Date().toISOString();
  const transformer = packageInfo("@itwin/imodel-transformer");
  const coreBackend = packageInfo("@itwin/core-backend");

  fs.mkdirSync(request.workDir, { recursive: true });
  // BENCH_PATCH=thinned-off sets core's disableThinnedNativeInstanceWorkflow (core 5 only; core 4 ignores it).
  const hostExtras: Record<string, unknown> = (process.env.BENCH_PATCH ?? "").split(",").includes("thinned-off")
    ? { disableThinnedNativeInstanceWorkflow: true }
    : {};
  await IModelHost.startup({
    cacheDir: path.join(request.workDir, "cache"),
    hubAccess: createLocalHubAccess(request.datasetDir, manifest),
    ...hostExtras,
  });
  Logger.initializeToConsole();
  Logger.setLevelDefault(LogLevel.Error);

  const toClose: Array<{ close(): void }> = [];
  let handle: WorkloadHandle | undefined;
  try {
    const openSource = async (which: "base" | "head") => {
      const db = await BriefcaseDb.open({
        fileName: path.join(request.datasetDir, manifest[which].file),
        readonly: true,
      });
      toClose.push(db);
      return db;
    };
    const openStandalone = (fileName: string) => {
      const db = StandaloneDb.openFile(fileName, OpenMode.ReadWrite);
      toClose.push(db);
      return db;
    };
    const createTarget = (fileName: string) => {
      const db = StandaloneDb.createEmpty(fileName, {
        rootSubject: { name: `${manifest.name} target` },
      });
      toClose.push(db);
      return db;
    };

    const workload = request.kind === "seed" ? "full" : request.workload;
    const targetFile = path.join(request.workDir, "target.bim");
    switch (workload) {
      case "full":
      case "full-noprov":
        handle = adapter.full(await openSource("base"), createTarget(targetFile), {
          provenance: workload === "full",
        });
        break;
      case "fork-init": {
        const branchFile = path.join(request.workDir, "branch.bim");
        fs.copyFileSync(path.join(request.datasetDir, manifest.base.file), branchFile);
        adapter.convertToStandalone(branchFile);
        handle = adapter.forkInit(await openSource("base"), openStandalone(branchFile));
        break;
      }
      case "changes": {
        if (!request.seedTargetFile || !fs.existsSync(request.seedTargetFile))
          throw new Error(`changes workload needs seed target ${request.seedTargetFile}`);
        fs.copyFileSync(request.seedTargetFile, targetFile);
        precacheChangesets(
          request.datasetDir,
          manifest,
          BriefcaseManager.getChangeSetsPath(manifest.iModelId)
        );
        handle = adapter.changes(
          await openSource("head"),
          openStandalone(targetFile),
          manifest.base.changeset.index + 1
        );
        break;
      }
    }

    const phases = await runPhases(handle);
    const digest = await computeDigest(handle.output);
    handle.dispose();
    handle = undefined;
    for (const db of toClose.splice(0).reverse()) db.close();

    if (request.kind === "seed") {
      if (!request.seedTargetFile) throw new Error("seed request needs seedTargetFile");
      fs.mkdirSync(path.dirname(request.seedTargetFile), { recursive: true });
      fs.copyFileSync(targetFile, request.seedTargetFile);
    }

    const result: WorkerResult = {
      armLabel: request.armLabel,
      kind: request.kind,
      workload: request.workload,
      sample: request.sample,
      measured: request.measured,
      transformerVersion: transformer.version,
      transformerPackageDir: transformer.dir,
      coreBackendVersion: coreBackend.version,
      nodeVersion: process.version,
      pid: process.pid,
      startedAt,
      phases,
      totalWallMs: phases.reduce((sum, p) => sum + p.wallMs, 0),
      totalCpuMs: phases.reduce((sum, p) => sum + p.cpuUserMs + p.cpuSystemMs, 0),
      peakRssBytes: process.resourceUsage().maxRSS * 1024,
      digest,
    };
    fs.writeFileSync(request.resultFile, `${JSON.stringify(result, undefined, 2)}\n`);
  } finally {
    try {
      handle?.dispose();
    } catch {}
    for (const db of toClose.reverse()) {
      try {
        db.close();
      } catch {}
    }
    await IModelHost.shutdown();
  }
}

export function main(adapter: ArmAdapter): void {
  runWorker(adapter).catch((error: unknown) => {
    process.stderr.write(`${error instanceof Error ? (error.stack ?? error.message) : String(error)}\n`);
    process.exitCode = 1;
  });
}
