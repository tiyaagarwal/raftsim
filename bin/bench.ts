#!/usr/bin/env node
/**
 * Benchmarks on the simulated network (time in ticks; read them as ms).
 *
 *   node bin/bench.ts                  # all three tables, as markdown
 *   node bin/bench.ts --only latency --seeds 5
 */
import { parseArgs } from "node:util";
import { measureBurst, measureCommitLatency, measureThroughput, type BenchOptions } from "../src/bench.ts";

const { values } = parseArgs({
  options: {
    seeds: { type: "string", default: "3" },
    only: { type: "string" },
  },
});
const seeds = Number(values.seeds);
if (!Number.isInteger(seeds) || seeds < 1) {
  console.error("--seeds must be a positive integer");
  process.exit(2);
}
const mean = (xs: readonly number[]): number => xs.reduce((a, b) => a + b, 0) / xs.length;
const across = <T>(opts: Omit<BenchOptions, "seed">, run: (o: BenchOptions) => T): T[] =>
  Array.from({ length: seeds }, (_, i) => run({ ...opts, seed: i + 1 }));

function latencyRow(label: string, opts: Omit<BenchOptions, "seed">): string {
  const r = across(opts, (o) => measureCommitLatency(o));
  return `| ${label} | ${mean(r.map((x) => x.mean)).toFixed(1)} | ${mean(r.map((x) => x.p50)).toFixed(1)} | ${mean(r.map((x) => x.p99)).toFixed(1)} |`;
}

function throughputRow(label: string, opts: Omit<BenchOptions, "seed">): string {
  const r = across(opts, (o) => measureThroughput(o));
  return `| ${label} | ${mean(r.map((x) => x.perThousandTicks)).toFixed(0)} | ${mean(r.map((x) => x.messagesPerEntry)).toFixed(1)} |`;
}

const want = (name: string): boolean => values.only === undefined || values.only === name;

if (want("latency")) {
  console.log("Commit latency of one write on an idle leader (ticks, mean over seeds)\n");
  console.log("| Cluster size | Drop rate | mean | p50 | p99 |\n|---|---|---|---|---|");
  for (const size of [3, 5, 7, 9]) {
    for (const dropRate of [0, 0.05, 0.2]) {
      console.log(latencyRow(`${size} | ${dropRate}`, { size, network: { dropRate } }));
    }
  }
  console.log();
}
if (want("throughput")) {
  console.log("Throughput with 32 writes in flight\n");
  console.log("| Cluster size | Entries committed per 1000 ticks | Messages per entry |\n|---|---|---|");
  for (const size of [3, 5, 7, 9]) console.log(throughputRow(`${size}`, { size }));
  console.log();
  console.log("| Max entries per AppendEntries | Entries committed per 1000 ticks | Messages per entry |\n|---|---|---|");
  for (const maxBatch of [1, 4, 16, 64]) console.log(throughputRow(`${maxBatch}`, { size: 5, raft: { maxBatch } }));
  console.log();
}
if (want("burst")) {
  console.log("A burst of 100 writes proposed at once on a 5-server cluster\n");
  console.log("| Batch delay (ticks) | Ticks until all committed | Messages per entry |\n|---|---|---|");
  for (const batchDelay of [0, 2, 5, 10, 20]) {
    const r = across({ size: 5, raft: { batchDelay } }, (o) => measureBurst(o));
    console.log(`| ${batchDelay} | ${mean(r.map((x) => x.ticks)).toFixed(1)} | ${mean(r.map((x) => x.messagesPerEntry)).toFixed(2)} |`);
  }
  console.log();
}
