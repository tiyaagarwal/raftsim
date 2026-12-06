#!/usr/bin/env node
/**
 * Fuzz the Raft implementation across many seeds.
 *
 *   node bin/fuzz.ts                         # seeds 1..200
 *   node bin/fuzz.ts --seeds 2000 --from 5000
 *   node bin/fuzz.ts --seed 1234 --trace     # replay one seed with an event trace
 *   node bin/fuzz.ts --snapshot-threshold 8  # compact aggressively, so followers need snapshots
 *   node bin/fuzz.ts --snapshot-threshold 8 --unsafe-snapshots  # snapshots drop sessions; caught
 *   node bin/fuzz.ts --batch-delay 10        # leaders hold proposals for 10 ticks to send them together
 *   node bin/fuzz.ts --pre-vote --check-quorum   # enable the liveness extensions
 *   node bin/fuzz.ts --transfers             # add leadership transfers to the fault mix
 *   node bin/fuzz.ts --membership           # add and remove servers while faults are injected
 *   node bin/fuzz.ts --unsafe-config         # allow multi-server changes; the config checker catches them
 *   node bin/fuzz.ts --unsafe                # enable the figure-8 bug and watch it get caught
 *   node bin/fuzz.ts --no-sessions           # clients retry without sessions; duplicates get caught
 *   node bin/fuzz.ts --unsafe-reads          # reads skip the leadership check; stale ones get caught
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
    "no-sessions": { type: "boolean", default: false },
    "unsafe-reads": { type: "boolean", default: false },
    "unsafe-snapshots": { type: "boolean", default: false },
    "pre-vote": { type: "boolean", default: false },
    "check-quorum": { type: "boolean", default: false },
    transfers: { type: "boolean", default: false },
    membership: { type: "boolean", default: false },
    "unsafe-config": { type: "boolean", default: false },
    readers: { type: "string", default: "3" },
    clients: { type: "string", default: "3" },
    "snapshot-threshold": { type: "string", default: "0" },
    "batch-delay": { type: "string", default: "0" },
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
const clients = int("clients", values.clients);

const readers = int("readers", values.readers);
const snapshotThreshold = int("snapshot-threshold", values["snapshot-threshold"]);
const batchDelay = int("batch-delay", values["batch-delay"]);
const switches = (["unsafe", "unsafe-reads", "unsafe-snapshots", "no-sessions", "pre-vote", "check-quorum", "transfers", "membership", "unsafe-config"] as const).filter((f) => values[f]);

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
        clients,
        readers,
        transfers: values.transfers,
        membership: values.membership,
        ...(values["no-sessions"] && { unsafeNoSessions: true }),
        raft: {
          snapshotThreshold,
          batchDelay,
          preVote: values["pre-vote"],
          checkQuorum: values["check-quorum"],
          unsafeCommitPreviousTerms: values.unsafe,
          unsafeLocalReads: values["unsafe-reads"],
          unsafeSnapshotWithoutSessions: values["unsafe-snapshots"],
          unsafeMultiServerChanges: values["unsafe-config"],
        },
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
  if (values.membership) {
    console.log(
      `  membership: ${sum((r) => r.configChanges)} changes accepted, ` +
        `final clusters of ${Math.min(...reports.map((r) => r.finalMembers.length))} to ` +
        `${Math.max(...reports.map((r) => r.finalMembers.length))} voters`,
    );
  }
  if (values.transfers) console.log(`  leadership transfers started: ${sum((r) => r.transfers)}`);
  console.log(
    `  clients: ${sum((r) => r.requests)} requests acknowledged exactly once, ${sum((r) => r.retries)} retried proposals`,
  );
  if (snapshotThreshold > 0) {
    console.log(
      `  compaction: ${sum((r) => r.compacted)} entries compacted (furthest node per seed), ` +
        `${sum((r) => r.installs)} snapshot installs delivered`,
    );
  }
  console.log(
    `  linearizability: ${sum((r) => r.operations)} client operations checked, including ${sum((r) => r.reads)} reads`,
  );
}
if (failures.length > 0) {
  const flags =
    switches.map((f) => ` --${f}`).join("") + (snapshotThreshold > 0 ? ` --snapshot-threshold ${snapshotThreshold}` : "") +
    (batchDelay > 0 ? ` --batch-delay ${batchDelay}` : "");
  console.log(`  replay with: node bin/fuzz.ts --seed ${failures[0]?.seed}${flags} --trace`);
  process.exitCode = 1;
}
