/** One node driven by hand-written messages, for edge cases a simulated network rarely lines up. */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { InvariantViolation } from "../src/invariants.ts";
import { RaftLog } from "../src/log.ts";
import { DEFAULT_RAFT_CONFIG, RaftNode, type Entry, type Message, type RaftConfig } from "../src/raft.ts";

const set = (term: number, value: string): Entry => ({ term, command: { kind: "set", key: "x", value, id: value } });

function follower(config: Partial<RaftConfig> = {}): { node: RaftNode; sent: Message[] } {
  const sent: Message[] = [];
  const node = new RaftNode(
    1,
    [2, 3],
    { currentTerm: 0, votedFor: null, log: new RaftLog(), snapshot: null },
    { random: () => 0, send: (_to, msg) => sent.push(msg), setTimer: () => () => {} },
    { ...DEFAULT_RAFT_CONFIG, ...config },
  );
  node.start();
  return { node, sent };
}

function append(prevLogIndex: number, prevLogTerm: number, entries: Entry[], leaderCommit: number, term = 1): Message {
  return { type: "AppendEntries", term, leader: 2, prevLogIndex, prevLogTerm, entries, leaderCommit, readRound: 0 };
}

const four = [set(1, "a"), set(1, "b"), set(1, "c"), set(1, "d")];

describe("RaftNode with crafted messages", () => {
  it("rejects unusable configurations", () => {
    assert.throws(() => follower({ electionTimeoutMin: 40 }), /heartbeat/);
    const state = { currentTerm: 0, votedFor: null, log: new RaftLog(), snapshot: null };
    const host = { random: () => 0, send: () => {}, setTimer: () => () => {} };
    assert.throws(() => new RaftNode(1, [1, 2], state, host, DEFAULT_RAFT_CONFIG), /peers/);
  });

  it("accepts a delayed append that starts inside its snapshot", () => {
    const { node, sent } = follower({ snapshotThreshold: 3 });
    node.receive(append(0, 0, four.slice(0, 3), 3));
    assert.equal(node.log.snapshotIndex, 3);
    node.receive(append(1, 1, four.slice(1), 4));
    assert.equal(node.kv.get("x"), "d");
    assert.deepEqual(sent.at(-1), { type: "AppendEntriesReply", term: 1, from: 1, success: true, matchIndex: 4, hint: 0, readRound: 0 });
    node.receive(append(0, 0, four.slice(0, 1), 4)); // ends before the snapshot does
    const reply = sent.at(-1);
    assert.ok(reply?.type === "AppendEntriesReply" && reply.success && reply.matchIndex === 3);
  });

  it("does not let a stale snapshot rewind the state machine", () => {
    const { node } = follower();
    node.receive(append(0, 0, four, 4));
    node.receive({
      type: "InstallSnapshot", term: 1, leader: 2, lastIncludedIndex: 2, lastIncludedTerm: 1,
      snapshot: { data: [["x", "b"]], sessions: [] }, members: [1, 2, 3], readRound: 0,
    });
    assert.equal(node.kv.get("x"), "d");
    assert.equal(node.lastApplied, 4);
    assert.equal(node.log.snapshotIndex, 0);
  });

  it("refuses to overwrite a committed entry, whatever the sender claims", () => {
    const { node } = follower();
    node.receive(append(0, 0, four, 4));
    assert.throws(
      () => node.receive(append(1, 1, [set(2, "z")], 4, 2)),
      (e: unknown) => e instanceof InvariantViolation && e.invariant === "StateMachineSafety",
    );
  });

  it("ignores a TimeoutNow from an earlier term", () => {
    const { node, sent } = follower();
    node.receive(append(0, 0, [], 0, 5));
    const count = sent.length;
    node.receive({ type: "TimeoutNow", term: 4, leader: 2 });
    assert.equal(node.role, "follower");
    assert.equal(sent.length, count);
    node.receive({ type: "TimeoutNow", term: 5, leader: 2 });
    assert.equal(node.role, "candidate");
    assert.equal(node.term, 6);
  });

  it("answers a PreVote without changing its term or vote", () => {
    const { node, sent } = follower({ preVote: true });
    node.receive({ type: "PreVote", term: 7, candidate: 3, lastLogIndex: 0, lastLogTerm: 0 });
    assert.deepEqual(sent.at(-1), { type: "PreVoteReply", term: 0, forTerm: 7, from: 1, granted: true });
    assert.equal(node.term, 0);
    node.receive(append(0, 0, [], 0)); // now it has a live leader
    node.receive({ type: "PreVote", term: 7, candidate: 3, lastLogIndex: 0, lastLogTerm: 0 });
    const reply = sent.at(-1);
    assert.ok(reply?.type === "PreVoteReply" && !reply.granted);
  });
});
