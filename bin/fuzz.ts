#!/usr/bin/env node
/**
 * Fuzz the Raft implementation across many seeds.
 *
 *   node bin/fuzz.ts                         # seeds 1..200
 *   node bin/fuzz.ts --seeds 2000 --from 5000
 *   node bin/fuzz.ts --seed 1234 --trace     # replay one seed with an event trace
 *   node bin/fuzz.ts --unsafe                # enable the figure-8 bug and watch it get caught
 */
import { parseArgs } from "node:util";
import { runChaos, type ChaosReport } from "../src/chaos.ts";

const { values } = parseArgs({
  options: {
    seeds: { type: "string", default: "200" },
    from: { type: "string", default: "1" },
    seed: { type: "string" },
    size: { type: "string", default: "5" },
    ticks: { type: "string", default: "20000" },
    unsafe: { type: "boolean", default: false },
    trace: { type: "boolean", default: false },
    "stop-on-failure": { type: "boolean", default: false },
  },
});

const int = (name: string, v: string | undefined): number => {
  const n = Number(v);
  if (!Number.isInteger(n)) {
    console.error(`--${name} must be an integer`);
    process.exit(2);
  }
  return n;
};

const seeds: number[] =
  values.seed !== undefined
    ? [int("seed", values.seed)]
    : Array.from({ length: int("seeds", values.seeds) }, (_, i) => int("from", values.from) + i);
const size = int("size", values.size);
const ticks = int("ticks", values.ticks);

const started = performance.now();
const failures: { seed: number; error: string }[] = [];
const reports: ChaosReport[] = [];

for (const seed of seeds) {
  try {
    reports.push(
      runChaos({
        seed,
        size,
        ticks,
        ...(values.unsafe && { raft: { unsafeCommitPreviousTerms: true } }),
        ...(values.trace && { trace: (line: string) => console.log(line) }),
      }),
    );
  } catch (err) {
    const error = err instanceof Error ? err.message : String(err);
    failures.push({ seed, error });
    console.log(`seed ${seed}: FAIL ${error}`);
    if (values["stop-on-failure"]) break;
  }
}

const secs = (performance.now() - started) / 1000;
const sum = (f: (r: ChaosReport) => number): number => reports.reduce((a, r) => a + f(r), 0);
console.log(
  `\n${reports.length + failures.length} seeds in ${secs.toFixed(1)}s: ${reports.length} passed, ${failures.length} failed`,
);
if (reports.length > 0) {
  console.log(
    `  totals: ${sum((r) => r.terms)} leader terms, ${sum((r) => r.committed)} committed entries, ` +
      `${sum((r) => r.crashes)} crashes, ${sum((r) => r.partitions)} partitions, ${sum((r) => r.messages)} messages`,
  );
}
if (failures.length > 0) {
  console.log(`  replay with: node bin/fuzz.ts --seed ${failures[0]?.seed}${values.unsafe ? " --unsafe" : ""} --trace`);
  process.exitCode = 1;
}
