import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Rng } from "../src/rng.ts";
import { Simulator } from "../src/sim.ts";

describe("Rng", () => {
  it("is deterministic per seed and differs across seeds", () => {
    const draw = (seed: number): number[] => {
      const r = new Rng(seed);
      return Array.from({ length: 8 }, () => r.next());
    };
    assert.deepEqual(draw(42), draw(42));
    assert.notDeepEqual(draw(1), draw(2));
  });

  it("keeps int() inside its half-open range", () => {
    const r = new Rng(7);
    for (let i = 0; i < 10_000; i++) {
      const v = r.int(3, 9);
      assert.ok(v >= 3 && v < 9 && Number.isInteger(v));
    }
    assert.throws(() => r.int(5, 5), RangeError);
  });

  it("shuffles into a permutation", () => {
    const out = new Rng(3).shuffle([1, 2, 3, 4, 5, 6]);
    assert.deepEqual([...out].sort(), [1, 2, 3, 4, 5, 6]);
  });
});

describe("Simulator", () => {
  it("runs events in time order, FIFO within a tick", () => {
    const sim = new Simulator();
    const seen: string[] = [];
    sim.schedule(5, () => seen.push("b"));
    sim.schedule(1, () => seen.push("a"));
    sim.schedule(5, () => seen.push("c"));
    sim.runUntil(10);
    assert.deepEqual(seen, ["a", "b", "c"]);
    assert.equal(sim.now, 10);
  });

  it("does not run cancelled events or events past the horizon", () => {
    const sim = new Simulator();
    const seen: number[] = [];
    const cancel = sim.schedule(2, () => seen.push(2));
    sim.schedule(3, () => seen.push(3));
    sim.schedule(20, () => seen.push(20));
    cancel();
    sim.runUntil(10);
    assert.deepEqual(seen, [3]);
    assert.equal(sim.processed, 1);
  });

  it("lets events schedule further events", () => {
    const sim = new Simulator();
    let ticks = 0;
    const tick = (): void => {
      ticks++;
      sim.schedule(10, tick);
    };
    sim.schedule(0, tick);
    sim.runUntil(95);
    assert.equal(ticks, 10); // t = 0, 10, ..., 90
  });

  it("rejects negative delays", () => {
    assert.throws(() => new Simulator().schedule(-1, () => {}), RangeError);
  });
});
