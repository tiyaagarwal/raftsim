import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { measureCommitLatency, measureThroughput, percentile } from "../src/bench.ts";

describe("percentile", () => {
  it("uses the nearest-rank definition", () => {
    const xs = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    assert.equal(percentile(xs, 50), 5);
    assert.equal(percentile(xs, 99), 10);
    assert.equal(percentile(xs, 0), 1);
    assert.ok(Number.isNaN(percentile([], 50)));
  });
});

describe("benchmarks", () => {
  it("commit latency is about two network round trips' worth and reproducible", () => {
    const opts = { size: 5, seed: 3 };
    const a = measureCommitLatency(opts, 30);
    assert.deepEqual(measureCommitLatency(opts, 30), a);
    // One-way delays are 1-20 ticks: a commit needs the slowest of the fastest majority both ways.
    assert.ok(a.p50 >= 2 && a.p50 <= 40, `p50 ${a.p50}`);
    assert.ok(a.p99 >= a.p50 && a.max >= a.p99);
  });

  it("a lossy network is slower at the tail", () => {
    const clean = measureCommitLatency({ size: 5, seed: 3 }, 100);
    const lossy = measureCommitLatency({ size: 5, seed: 3, network: { dropRate: 0.2 } }, 100);
    assert.ok(lossy.p99 > clean.p99, `${lossy.p99} vs ${clean.p99}`);
  });

  it("a bigger batch limit commits more per tick", () => {
    const one = measureThroughput({ size: 3, seed: 3, raft: { maxBatch: 1 } }, 16, 1_000);
    const many = measureThroughput({ size: 3, seed: 3, raft: { maxBatch: 64 } }, 16, 1_000);
    assert.ok(many.perThousandTicks > one.perThousandTicks * 2, `${many.perThousandTicks} vs ${one.perThousandTicks}`);
  });
});
