import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Cluster } from "../src/cluster.ts";
import type { Command, RaftNode } from "../src/raft.ts";

let nextId = 0;
const set = (key: string, value: string): Command => ({ kind: "set", key, value, id: `c${++nextId}` });

function electLeader(c: Cluster): RaftNode {
  assert.ok(
    c.runUntil(() => c.leader() !== null, 5_000),
    "no leader elected",
  );
  return c.leader() as RaftNode;
}

function waitApplied(c: Cluster, key: string, value: string, nodes = c.upNodes()): void {
  assert.ok(
    c.runUntil(() => nodes.every((n) => n.kv.get(key) === value), 5_000),
    `${key}=${value} not applied on all of ${nodes.map((n) => n.id).join(",")}`,
  );
}

/**
 * Client-style write: keep retrying against whoever currently leads until the
 * write is applied everywhere. A leader that was deposed but has not heard yet
 * may accept a write and later discard it, which is correct Raft behaviour.
 */
function writeEverywhere(c: Cluster, key: string, value: string): void {
  const cmd = set(key, value);
  const id = (cmd as Extract<Command, { kind: "set" | "append" }>).id;
  assert.ok(
    c.runUntil(() => {
      const l = c.leader();
      if (l !== null && !l.log.entries().some((e) => e.command.kind === "set" && e.command.id === id)) l.propose(cmd);
      return c.upNodes().every((n) => n.kv.get(key) === value);
    }, 10_000),
    `${key}=${value} never applied everywhere`,
  );
}

describe("leader election", () => {
  it("elects exactly one leader in a healthy cluster", () => {
    const c = new Cluster({ size: 5, seed: 1 });
    const leader = electLeader(c);
    c.runFor(2_000);
    const leaders = c.upNodes().filter((n) => n.role === "leader");
    assert.deepEqual(
      leaders.map((n) => n.id),
      [leader.id],
    );
    assert.ok(c.upNodes().every((n) => n.leaderId === leader.id && n.term === leader.term));
  });

  it("a single-node cluster elects itself and commits alone", () => {
    const c = new Cluster({ size: 1, seed: 1 });
    const leader = electLeader(c);
    assert.ok(leader.propose(set("a", "1")).ok);
    assert.equal(leader.kv.get("a"), "1");
  });

  it("re-elects after the leader crashes, in a higher term", () => {
    const c = new Cluster({ size: 3, seed: 2 });
    const first = electLeader(c);
    c.crash(first.id);
    const second = electLeader(c);
    assert.notEqual(second.id, first.id);
    assert.ok(second.term > first.term);
  });
});

describe("log replication", () => {
  it("replicates writes to every node in order", () => {
    const c = new Cluster({ size: 5, seed: 3 });
    const leader = electLeader(c);
    for (let i = 0; i < 20; i++) assert.ok(leader.propose(set("x", String(i))).ok);
    waitApplied(c, "x", "19");
    const logs = c.upNodes().map((n) => JSON.stringify(n.log.entries()));
    assert.equal(new Set(logs).size, 1);
  });

  it("rejects proposals on followers and points at the leader", () => {
    const c = new Cluster({ size: 3, seed: 4 });
    const leader = electLeader(c);
    c.runFor(200);
    const follower = c.upNodes().find((n) => n.id !== leader.id) as RaftNode;
    assert.deepEqual(follower.propose(set("a", "1")), { ok: false, leaderHint: leader.id });
  });

  it("keeps committed writes across a leader crash", () => {
    const c = new Cluster({ size: 5, seed: 5 });
    const leader = electLeader(c);
    leader.propose(set("k", "committed"));
    waitApplied(c, "k", "committed");
    c.crash(leader.id);
    const next = electLeader(c);
    assert.equal(next.kv.get("k"), "committed");
  });

  it("catches up a restarted follower from persistent state", () => {
    const c = new Cluster({ size: 3, seed: 6 });
    const leader = electLeader(c);
    const follower = c.upNodes().find((n) => n.id !== leader.id) as RaftNode;
    c.crash(follower.id);
    for (let i = 0; i < 100; i++) leader.propose(set("n", String(i)));
    c.runFor(500);
    c.restart(follower.id);
    const revived = c.node(follower.id) as RaftNode;
    waitApplied(c, "n", "99", [revived]);
    assert.equal(revived.lastLogIndex, leader.lastLogIndex);
  });

  it("tolerates heavy message loss, duplication and reordering", () => {
    const c = new Cluster({
      size: 5,
      seed: 7,
      network: { minDelay: 1, maxDelay: 80, dropRate: 0.2, duplicateRate: 0.2 },
    });
    let proposed = 0;
    assert.ok(
      c.runUntil(() => {
        const l = c.leader();
        if (l !== null && proposed < 30 && l.propose(set("lossy", String(proposed))).ok) proposed++;
        return proposed === 30;
      }, 50_000),
    );
    assert.ok(c.runUntil(() => {
      const l = c.leader();
      return l !== null && c.upNodes().every((n) => n.lastApplied === l.commitIndex && n.commitIndex === l.lastLogIndex);
    }, 50_000));
  });
});

describe("network partitions", () => {
  it("a minority leader cannot commit; its uncommitted writes are discarded after healing", () => {
    const c = new Cluster({ size: 5, seed: 8 });
    const old = electLeader(c);
    old.propose(set("base", "1"));
    waitApplied(c, "base", "1");

    const others = c.ids.filter((id) => id !== old.id);
    const minority = [old.id, others[0] as number];
    const majority = others.slice(1);
    c.partition(minority, majority);

    const doomed = old.propose(set("doomed", "x"));
    assert.ok(doomed.ok);
    c.runFor(1_000);
    assert.ok(old.commitIndex < doomed.index, "minority leader must not commit");

    assert.ok(c.runUntil(() => majority.some((id) => c.node(id)?.role === "leader"), 5_000));
    const fresh = c.leader() as RaftNode;
    assert.ok(majority.includes(fresh.id));
    fresh.propose(set("winner", "y"));
    waitApplied(c, "winner", "y", majority.map((id) => c.node(id) as RaftNode));

    c.heal();
    waitApplied(c, "winner", "y");
    assert.equal(old.role, "follower");
    assert.ok(c.upNodes().every((n) => !n.kv.has("doomed")));
    assert.ok(c.upNodes().every((n) => !n.log.entries().some((e) => e.command.kind === "set" && e.command.key === "doomed")));
  });

  it("makes no progress without a majority, then recovers", () => {
    const c = new Cluster({ size: 5, seed: 9 });
    electLeader(c);
    c.partition([1, 2], [3, 4], [5]);
    c.runFor(1_000);
    const before = Math.max(...c.upNodes().map((n) => n.commitIndex));
    c.propose(set("blocked", "1"));
    c.runFor(3_000);
    assert.equal(Math.max(...c.upNodes().map((n) => n.commitIndex)), before, "nothing commits without a majority");
    c.heal();
    writeEverywhere(c, "after", "1");
  });
});

describe("determinism", () => {
  it("the same seed produces the same history", () => {
    const run = (): string => {
      const lines: string[] = [];
      let id = 0;
      const write = (key: string, value: string): Command => ({ kind: "set", key, value, id: `d${++id}` });
      const c = new Cluster({ size: 5, seed: 99, network: { dropRate: 0.1, maxDelay: 50 }, trace: (l) => lines.push(l) });
      for (let i = 0; i < 10; i++) {
        c.runFor(400);
        c.propose(write("d", String(i)));
        if (i === 4) c.crash((c.leader() ?? c.upNodes()[0] as RaftNode).id);
      }
      return JSON.stringify([lines, c.ids.map((id) => c.logOf(id).entries())]);
    };
    assert.equal(run(), run());
  });
});
