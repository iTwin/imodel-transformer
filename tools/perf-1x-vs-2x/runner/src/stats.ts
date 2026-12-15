/*
 * Summary statistics for the runner. Arm B is compared against arm A: ratio = median(B) / median(A),
 * so a ratio below 1 means B is faster.
 */
import type { OutputDigest, Workload, WorkerResult } from "../../shared/protocol";
import { workloadDescriptions } from "../../shared/protocol";

export interface RunInfo {
  readonly startedAt: string;
  readonly finishedAt: string;
  readonly arms: readonly string[];
  readonly samplesPerArm: number;
  readonly warmupPerArm: number;
  readonly nodeArgs: readonly string[];
  readonly bootstrapSeed: number;
  readonly dataset: {
    readonly name: string;
    readonly description?: string;
    readonly origin: string;
    readonly contentHash: string;
    readonly base: { id: string; index: number };
    readonly head: { id: string; index: number };
    readonly changesets: number;
    readonly bytes: number;
  };
  readonly environment: Readonly<Record<string, string | number>>;
}

export interface Stats {
  readonly n: number;
  readonly median: number;
  readonly mean: number;
  readonly stdev: number;
  /** Coefficient of variation, stdev / mean. */
  readonly cv: number;
  readonly min: number;
  readonly max: number;
}

export interface Ratio {
  readonly ratio: number;
  readonly ciLow: number;
  readonly ciHigh: number;
  readonly verdict: "B faster" | "B slower" | "no significant difference";
}

export interface ArmSummary {
  readonly label: string;
  readonly transformerVersion: string;
  readonly coreBackendVersion: string;
  readonly nodeVersion: string;
  readonly wallMs: Stats;
  readonly cpuMs: Stats;
  readonly peakRssMiB: Stats;
  readonly phaseMedianWallMs: Readonly<Record<string, number>>;
  /** Distinct output digests across this arm's samples; more than one means nondeterministic output. */
  readonly digests: readonly string[];
}

export interface WorkloadSummary {
  readonly workload: Workload;
  readonly description: string;
  readonly a: ArmSummary;
  readonly b: ArmSummary;
  readonly wall: Ratio;
  /** Geometric mean of back-to-back pair ratios; usually the most drift-resistant estimate. */
  readonly pairedWall: Ratio;
  readonly pairedCpu: Ratio;
  readonly cpu: Ratio;
  readonly peakRss: Ratio;
  readonly outputsMatch: boolean;
  /** Per-class row counts that differ between arms (first digest of each arm). */
  readonly countDifferences: Readonly<Record<string, { a: number; b: number }>>;
}

export interface Summary {
  readonly run: RunInfo;
  readonly workloads: readonly WorkloadSummary[];
}

function median(sorted: readonly number[]): number {
  const mid = sorted.length >> 1;
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

export function stats(values: readonly number[]): Stats {
  const sorted = [...values].sort((x, y) => x - y);
  const n = sorted.length;
  const mean = sorted.reduce((s, v) => s + v, 0) / n;
  const stdev = n > 1 ? Math.sqrt(sorted.reduce((s, v) => s + (v - mean) ** 2, 0) / (n - 1)) : 0;
  return { n, median: median(sorted), mean, stdev, cv: mean ? stdev / mean : 0, min: sorted[0], max: sorted[n - 1] };
}

function mulberry32(seed: number) {
  let s = seed >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = s;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** Ratio of medians B/A with a seeded percentile-bootstrap 95% confidence interval. */
export function ratioOfMedians(a: readonly number[], b: readonly number[], seed: number, iterations = 5000): Ratio {
  const random = mulberry32(seed);
  const resampleMedian = (values: readonly number[]) => {
    const sample = Array.from({ length: values.length }, () => values[Math.floor(random() * values.length)]);
    return median(sample.sort((x, y) => x - y));
  };
  const ratios: number[] = [];
  for (let i = 0; i < iterations; ++i) ratios.push(resampleMedian(b) / resampleMedian(a));
  ratios.sort((x, y) => x - y);
  const ciLow = ratios[Math.floor(0.025 * iterations)];
  const ciHigh = ratios[Math.ceil(0.975 * iterations) - 1];
  const ratio = stats(b).median / stats(a).median;
  const verdict = ciHigh < 1 ? "B faster" : ciLow > 1 ? "B slower" : "no significant difference";
  return { ratio, ciLow, ciHigh, verdict };
}

function unique<T>(values: readonly T[]): T[] {
  return [...new Set(values)];
}

/**
 * Paired comparison: samples i of A and B ran back to back (ABBA), so B_i / A_i cancels slow drift such as
 * thermal throttling or background load. Reports the geometric mean of pair ratios with a bootstrap 95% CI.
 */
export function pairedRatio(a: readonly number[], b: readonly number[], seed: number, iterations = 5000): Ratio {
  const n = Math.min(a.length, b.length);
  const logs = Array.from({ length: n }, (_, i) => Math.log(b[i] / a[i]));
  const random = mulberry32(seed);
  const meanOf = (values: readonly number[]) => values.reduce((s, v) => s + v, 0) / values.length;
  const means: number[] = [];
  for (let i = 0; i < iterations; ++i)
    means.push(meanOf(Array.from({ length: n }, () => logs[Math.floor(random() * n)])));
  means.sort((x, y) => x - y);
  const ciLow = Math.exp(means[Math.floor(0.025 * iterations)]);
  const ciHigh = Math.exp(means[Math.ceil(0.975 * iterations) - 1]);
  const verdict = ciHigh < 1 ? "B faster" : ciLow > 1 ? "B slower" : "no significant difference";
  return { ratio: Math.exp(meanOf(logs)), ciLow, ciHigh, verdict };
}

function summarizeArm(label: string, results: readonly WorkerResult[]): ArmSummary {
  const phaseNames = unique(results.flatMap((r) => r.phases.map((p) => p.name)));
  const phaseMedianWallMs: Record<string, number> = {};
  for (const name of phaseNames)
    phaseMedianWallMs[name] = stats(results.map((r) => r.phases.find((p) => p.name === name)?.wallMs ?? 0)).median;
  return {
    label,
    transformerVersion: unique(results.map((r) => r.transformerVersion)).join(", "),
    coreBackendVersion: unique(results.map((r) => r.coreBackendVersion)).join(", "),
    nodeVersion: unique(results.map((r) => r.nodeVersion)).join(", "),
    wallMs: stats(results.map((r) => r.totalWallMs)),
    cpuMs: stats(results.map((r) => r.totalCpuMs)),
    peakRssMiB: stats(results.map((r) => r.peakRssBytes / 2 ** 20)),
    phaseMedianWallMs,
    digests: unique(results.map((r) => r.digest.hash)),
  };
}

function countDifferences(a: OutputDigest, b: OutputDigest) {
  const diffs: Record<string, { a: number; b: number }> = {};
  for (const key of unique([...Object.keys(a.counts), ...Object.keys(b.counts)]).sort()) {
    const ca = a.counts[key] ?? 0;
    const cb = b.counts[key] ?? 0;
    if (ca !== cb) diffs[key] = { a: ca, b: cb };
  }
  return diffs;
}

export function summarize(run: RunInfo, workloads: readonly Workload[], results: readonly WorkerResult[]): Summary {
  const [labelA, labelB] = run.arms;
  return {
    run,
    workloads: workloads.map((workload, i): WorkloadSummary => {
      const ra = results.filter((r) => r.workload === workload && r.armLabel === labelA).sort((x, y) => x.sample - y.sample);
      const rb = results.filter((r) => r.workload === workload && r.armLabel === labelB).sort((x, y) => x.sample - y.sample);
      const a = summarizeArm(labelA, ra);
      const b = summarizeArm(labelB, rb);
      const seed = run.bootstrapSeed + i * 3;
      return {
        workload,
        description: workloadDescriptions[workload],
        a,
        b,
        wall: ratioOfMedians(ra.map((r) => r.totalWallMs), rb.map((r) => r.totalWallMs), seed),
        pairedWall: pairedRatio(ra.map((r) => r.totalWallMs), rb.map((r) => r.totalWallMs), seed + 101),
        pairedCpu: pairedRatio(ra.map((r) => r.totalCpuMs), rb.map((r) => r.totalCpuMs), seed + 102),
        cpu: ratioOfMedians(ra.map((r) => r.totalCpuMs), rb.map((r) => r.totalCpuMs), seed + 1),
        peakRss: ratioOfMedians(ra.map((r) => r.peakRssBytes), rb.map((r) => r.peakRssBytes), seed + 2),
        outputsMatch: a.digests.length === 1 && b.digests.length === 1 && a.digests[0] === b.digests[0],
        countDifferences: countDifferences(ra[0].digest, rb[0].digest),
      };
    }),
  };
}

const ms = (v: number) => `${v.toFixed(0)} ms`;
const pct = (v: number) => `${(v * 100).toFixed(1)}%`;
const ratio = (r: Ratio) => `${r.ratio.toFixed(3)} [${r.ciLow.toFixed(3)}, ${r.ciHigh.toFixed(3)}]`;

export function renderMarkdown(summary: Summary): string {
  const { run } = summary;
  const [labelA, labelB] = run.arms;
  const lines: string[] = [
    `# Transformer benchmark: ${labelA} (A) vs ${labelB} (B)`,
    "",
    `- Dataset: **${run.dataset.name}** (${run.dataset.origin}), changesets #${run.dataset.base.index}→#${run.dataset.head.index} (${run.dataset.changesets}), ${(run.dataset.bytes / 2 ** 20).toFixed(1)} MiB, content hash \`${run.dataset.contentHash.slice(0, 16)}\``,
    `- Samples: ${run.samplesPerArm} measured + ${run.warmupPerArm} warm-up per arm per workload, fresh process each, ABBA order, node ${run.nodeArgs.join(" ")}`,
    `- Environment: ${Object.entries(run.environment).map(([k, v]) => `${k}=${v}`).join(", ")}`,
    `- Run: ${run.startedAt} → ${run.finishedAt}`,
    "",
    "Ratios are B / A; below 1 means B is faster. **Paired** = geometric mean of back-to-back sample ratios (most drift-resistant). Compare against an A/A run on the same machine to know the noise floor.",
    "",
    "| Workload | A median | B median | Paired wall ratio [95% CI] | Verdict (paired) | Paired CPU ratio [95% CI] | Ratio of medians [95% CI] | Peak RSS A → B | CV A / B | Outputs |",
    "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
  ];
  for (const w of summary.workloads) {
    const outputs = w.outputsMatch ? "match" : Object.keys(w.countDifferences).length ? "**counts differ**" : "**content differs**";
    lines.push(
      `| ${w.workload} | ${ms(w.a.wallMs.median)} | ${ms(w.b.wallMs.median)} | ${ratio(w.pairedWall)} | ${w.pairedWall.verdict} | ${ratio(w.pairedCpu)} | ${ratio(w.wall)} | ${w.a.peakRssMiB.median.toFixed(0)} → ${w.b.peakRssMiB.median.toFixed(0)} MiB | ${pct(w.a.wallMs.cv)} / ${pct(w.b.wallMs.cv)} | ${outputs} |`
    );
  }
  lines.push("", "## Details", "");
  for (const w of summary.workloads) {
    lines.push(`### ${w.workload}`, "", w.description, "");
    lines.push("| | A | B |", "| --- | --- | --- |");
    lines.push(`| Label | ${w.a.label} | ${w.b.label} |`);
    lines.push(`| Transformer | ${w.a.transformerVersion} | ${w.b.transformerVersion} |`);
    lines.push(`| core-backend | ${w.a.coreBackendVersion} | ${w.b.coreBackendVersion} |`);
    lines.push(`| Wall median / mean ± sd | ${ms(w.a.wallMs.median)} / ${ms(w.a.wallMs.mean)} ± ${ms(w.a.wallMs.stdev)} | ${ms(w.b.wallMs.median)} / ${ms(w.b.wallMs.mean)} ± ${ms(w.b.wallMs.stdev)} |`);
    lines.push(`| Wall min–max | ${ms(w.a.wallMs.min)}–${ms(w.a.wallMs.max)} | ${ms(w.b.wallMs.min)}–${ms(w.b.wallMs.max)} |`);
    lines.push(`| CPU median | ${ms(w.a.cpuMs.median)} | ${ms(w.b.cpuMs.median)} |`);
    const phases = [...new Set([...Object.keys(w.a.phaseMedianWallMs), ...Object.keys(w.b.phaseMedianWallMs)])];
    for (const p of phases)
      lines.push(`| Phase \`${p}\` median | ${w.a.phaseMedianWallMs[p] !== undefined ? ms(w.a.phaseMedianWallMs[p]) : "–"} | ${w.b.phaseMedianWallMs[p] !== undefined ? ms(w.b.phaseMedianWallMs[p]) : "–"} |`);
    lines.push(`| Distinct output digests | ${w.a.digests.length} | ${w.b.digests.length} |`);
    lines.push("");
    const diffs = Object.entries(w.countDifferences);
    if (diffs.length) {
      lines.push("Row-count differences (A → B):", "");
      for (const [key, v] of diffs) lines.push(`- \`${key}\`: ${v.a} → ${v.b}`);
      lines.push("");
    }
  }
  return `${lines.join("\n")}\n`;
}
