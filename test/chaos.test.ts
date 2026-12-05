import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { runChaos } from "../src/chaos.ts";
import { InvariantViolation, SafetyChecker } from "../src/invariants.ts";
import { RaftLog } from "../src/log.ts";
import type { Entry } from "../src/raft.ts";

const set = (term: number, id: string): Entry => ({ term, command: { kind: "set", key: "k", value: id, id } });

describe("SafetyChecker", () => {
  it("flags two leaders in one term", () => {
    const c = new SafetyChecker();
    c.leaderElected(1, 3, new RaftLog());
    assert.throws(() => c.leaderElected(2, 3, new RaftLog()), (e: unknown) => e instanceof InvariantViolation && e.invariant === "ElectionSafety");
  });

  it("flags a leader missing a committed entry", () => {
    const c = new SafetyChecker();
    c.entryCommitted(1, 1, set(1, "a"));
    assert.throws(() => c.leaderElected(2, 2, new RaftLog([set(2, "b")])), /LeaderCompleteness/);
  });

  it("flags two different entries committed at one index", () => {
    const c = new SafetyChecker();
    c.entryCommitted(1, 1, set(1, "a"));
    assert.throws(() => c.entryCommitted(2, 1, set(2, "b")), /StateMachineSafety/);
  });

  it("flags out-of-order or uncommitted applies", () => {
    const c = new SafetyChecker();
    c.nodeStarted(1);
    c.entryCommitted(1, 1, set(1, "a"));
    c.entryCommitted(1, 2, set(1, "b"));
    assert.throws(() => c.entryApplied(1, 2, set(1, "b")), /AppliedInOrder/);
    c.entryApplied(1, 1, set(1, "a"));
    assert.throws(() => c.entryApplied(1, 2, set(1, "zzz")), /StateMachineSafety/);
  });

  it("accepts a snapshot only if it equals a replay of the committed entries", () => {
    const c = new SafetyChecker();
    c.entryCommitted(1, 1, set(1, "a"));
    c.entryCommitted(1, 2, set(1, "b"));
    c.nodeStarted(2);
    c.snapshotLoaded(2, 2, { data: [["k", "b"]], sessions: [] });
    c.entryCommitted(1, 3, set(1, "c"));
    c.entryApplied(2, 3, set(1, "c")); // applying resumes after the snapshot
    c.nodeStarted(3);
    c.snapshotLoaded(3, 1, { data: [["k", "a"]], sessions: [] }); // an older index still replays correctly
    assert.throws(() => c.snapshotLoaded(3, 2, { data: [["k", "a"]], sessions: [] }), /SnapshotIntegrity/);
    assert.throws(() => c.snapshotLoaded(2, 1, { data: [["k", "a"]], sessions: [] }), /AppliedInOrder/);
    assert.throws(() => c.snapshotLoaded(3, 9, { data: [], sessions: [] }), /never committed/);
  });

  it("flags logs that agree on a term but differ below it", () => {
    const c = new SafetyChecker();
    const logs = new Map([
      [1, new RaftLog([set(1, "a"), set(2, "x")])],
      [2, new RaftLog([set(1, "b"), set(2, "x")])],
    ]);
    assert.throws(() => c.checkLogs(logs), /LogMatching/);
    c.checkLogs(new Map([[1, new RaftLog([set(1, "a"), set(2, "x")])], [2, new RaftLog([set(1, "a"), set(3, "y")])]]));
  });
});

describe("chaos", () => {
  it("keeps every safety invariant and recovers across 300 seeds", () => {
    for (let seed = 1; seed <= 300; seed++) {
      const r = runChaos({ seed });
      assert.ok(r.committed > 0, `seed ${seed} committed nothing`);
    }
  });

  it("works for 3- and 7-node clusters", () => {
    for (let seed = 1; seed <= 60; seed++) {
      runChaos({ seed, size: 3 });
      runChaos({ seed, size: 7 });
    }
  });

  it("catches the figure-8 bug when previous-term commits are allowed", () => {
    // Seed 2425 is a known reproduction: an entry from term 1 is "committed" by
    // replica count, then a node holding a conflicting term-2 entry wins term 7.
    assert.throws(
      () => runChaos({ seed: 2425, raft: { unsafeCommitPreviousTerms: true } }),
      (e: unknown) => e instanceof InvariantViolation && e.invariant === "LeaderCompleteness",
    );
    // The same schedule is safe with the real commit rule.
    assert.doesNotThrow(() => runChaos({ seed: 2425 }));
  });
});

describe("compaction under chaos", () => {
  it("keeps every invariant with aggressive snapshot thresholds", () => {
    let installs = 0;
    for (const snapshotThreshold of [1, 5, 25]) {
      for (let seed = 1; seed <= 60; seed++) {
        const r = runChaos({ seed, raft: { snapshotThreshold } });
        assert.ok(r.compacted > 0, `seed ${seed} never compacted`);
        installs += r.installs;
      }
    }
    assert.ok(installs > 0, "no follower ever needed a snapshot, so InstallSnapshot is untested");
  });

  it("catches a snapshot that leaves out the session table", () => {
    assert.throws(
      () => runChaos({ seed: 1, raft: { snapshotThreshold: 10, unsafeSnapshotWithoutSessions: true } }),
      (e: unknown) => e instanceof InvariantViolation && e.invariant === "SnapshotIntegrity",
    );
  });
});

describe("client sessions", () => {
  it("absorb retries: every acknowledged request is applied exactly once", () => {
    let retries = 0;
    for (let seed = 1; seed <= 100; seed++) {
      const r = runChaos({ seed, clients: 4 });
      assert.ok(r.requests > 0, `seed ${seed} acknowledged no client requests`);
      retries += r.retries;
    }
    assert.ok(retries > 0, "the scenario never made a client retry, so it tests nothing");
  });

  it("without sessions, retried requests are double-applied and the check catches it", () => {
    assert.throws(
      () => runChaos({ seed: 1, unsafeNoSessions: true }),
      (e: unknown) => e instanceof InvariantViolation && e.invariant === "ExactlyOnce",
    );
  });
});

describe("reads under chaos", () => {
  it("stay linearizable with ReadIndex while leaders crash and partitions form", () => {
    let reads = 0;
    for (let seed = 1; seed <= 100; seed++) {
      const r = runChaos({ seed, readers: 4 });
      assert.ok(r.operations > r.reads, "history should hold writes as well as reads");
      reads += r.reads;
    }
    assert.ok(reads > 1_000, `only ${reads} reads were answered`);
  });

  it("without the leadership check, a stale read is caught as non-linearizable", () => {
    assert.throws(
      () => runChaos({ seed: 11, raft: { unsafeLocalReads: true } }),
      (e: unknown) => e instanceof InvariantViolation && e.invariant === "Linearizability",
    );
    assert.doesNotThrow(() => runChaos({ seed: 11 }));
  });
});
