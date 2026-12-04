/**
 * Linearizability checker for a key-value store of string registers.
 *
 * A history is linearizable if every operation can be given a single point in
 * time, between its invocation and its response, such that running the
 * operations one at a time in that order produces the observed results.
 *
 * This is the Wing & Gong search with Lowe's memoisation (the approach used by
 * Knossos and Porcupine): repeatedly pick an operation that no unlinearized
 * operation finished before, apply it to a model, and backtrack when stuck,
 * never revisiting a (set of linearized operations, model state) pair. Keys are
 * independent objects, so each key is checked separately (linearizability is
 * composable), which keeps the search small.
 *
 * An operation with no response may have taken effect at any time after its
 * invocation, or never; the search is free to do either.
 */
import type { HistoryRecord, Operation } from "./history.ts";

/** Distinct search states allowed per key before giving up (the problem is NP-complete). */
export const DEFAULT_MAX_STATES = 1_000_000;

export class SearchBudgetExceeded extends Error {
  constructor(key: string, states: number) {
    super(`linearizability of key ${key} is undecided after ${states} search states`);
    this.name = "SearchBudgetExceeded";
  }
}

export type CheckResult =
  | { readonly ok: true }
  | {
      readonly ok: false;
      readonly key: string;
      /** The longest sequence of operations that could be linearized before the search got stuck. */
      readonly longestPrefix: readonly HistoryRecord[];
      /** The earliest-returning completed operation that sequence is missing. */
      readonly stuckOn: HistoryRecord;
    };

type Value = string | undefined;

/** The sequential specification: the next state, or null if `record` cannot happen in `state`. */
function step(state: Value, record: HistoryRecord): { readonly state: Value } | null {
  const op: Operation = record.op;
  switch (op.kind) {
    case "set":
      return { state: op.value };
    case "append":
      return { state: (state ?? "") + op.value };
    case "get":
      return record.output === state ? { state } : null;
  }
}

/** Invocation and response events of the not-yet-linearized operations, in time order. */
interface Node {
  readonly id: number;
  readonly record: HistoryRecord;
  /** For an invocation: its response event, or null if it never returned. */
  ret: Node | null;
  readonly isCall: boolean;
  prev: Node | null;
  next: Node | null;
}

function eventList(records: readonly HistoryRecord[]): Node {
  const events: { at: number; node: Node }[] = [];
  records.forEach((record, id) => {
    const call: Node = { id, record, isCall: true, ret: null, prev: null, next: null };
    events.push({ at: record.invoked, node: call });
    if (record.returned !== null) {
      call.ret = { id, record, isCall: false, ret: null, prev: null, next: null };
      events.push({ at: record.returned, node: call.ret });
    }
  });
  events.sort((a, b) => a.at - b.at);
  const head: Node = { id: -1, record: records[0] as HistoryRecord, isCall: false, ret: null, prev: null, next: null };
  let tail = head;
  for (const { node } of events) {
    tail.next = node;
    node.prev = tail;
    tail = node;
  }
  return head;
}

function unlink(node: Node): void {
  (node.prev as Node).next = node.next;
  if (node.next !== null) node.next.prev = node.prev;
}

/** Undo `unlink`; valid only in reverse order of unlinking. */
function relink(node: Node): void {
  (node.prev as Node).next = node;
  if (node.next !== null) node.next.prev = node;
}

function checkKey(key: string, records: readonly HistoryRecord[], maxStates: number): CheckResult {
  const head = eventList(records);
  let remaining = records.filter((r) => r.returned !== null).length;
  let state: Value;
  let linearized = 0n;
  const seen = new Set<string>();
  const stack: { call: Node; previous: Value }[] = [];
  let longest: HistoryRecord[] = [];
  let stuckOn: HistoryRecord | null = null;

  let node = head.next;
  while (remaining > 0) {
    // While a completed operation remains, its response is still in the list,
    // so the walk cannot run off the end before reaching a response.
    const at = node as Node;
    if (at.isCall) {
      const result = step(state, at.record);
      if (result !== null) {
        const mask = linearized | (1n << BigInt(at.id));
        const memo = `${mask.toString(36)}:${result.state === undefined ? "-" : `+${result.state}`}`;
        if (!seen.has(memo)) {
          if (seen.size >= maxStates) throw new SearchBudgetExceeded(key, seen.size);
          seen.add(memo);
          stack.push({ call: at, previous: state });
          state = result.state;
          linearized = mask;
          if (at.ret !== null) {
            unlink(at.ret);
            remaining--;
          }
          unlink(at);
          node = head.next;
          continue;
        }
      }
      node = at.next;
      continue;
    }
    // Reached the response of an operation that is not linearized: nothing
    // later may go first, so undo the most recent choice and try the next one.
    if (stuckOn === null || stack.length > longest.length) {
      longest = stack.map((f) => f.call.record);
      stuckOn = at.record;
    }
    const frame = stack.pop();
    if (frame === undefined) return { ok: false, key, longestPrefix: longest, stuckOn };
    const { call } = frame;
    relink(call);
    if (call.ret !== null) {
      relink(call.ret);
      remaining++;
    }
    state = frame.previous;
    linearized &= ~(1n << BigInt(call.id));
    node = call.next;
  }
  return { ok: true };
}

/** Throws SearchBudgetExceeded rather than guess when a history is too tangled to decide. */
export function checkLinearizable(history: readonly HistoryRecord[], maxStates = DEFAULT_MAX_STATES): CheckResult {
  const byKey = new Map<string, HistoryRecord[]>();
  for (const record of history) {
    // A read that never returned constrains nothing.
    if (record.op.kind === "get" && record.returned === null) continue;
    const list = byKey.get(record.op.key);
    if (list === undefined) byKey.set(record.op.key, [record]);
    else list.push(record);
  }
  for (const [key, records] of byKey) {
    const result = checkKey(key, records, maxStates);
    if (!result.ok) return result;
  }
  return { ok: true };
}
