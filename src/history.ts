/**
 * Records what clients observed: when each operation was invoked, when it
 * returned and what it returned. This is all a linearizability checker may
 * look at; it knows nothing about Raft.
 */

export type Operation =
  | { readonly kind: "set" | "append"; readonly key: string; readonly value: string }
  | { readonly kind: "get"; readonly key: string };

export interface HistoryRecord {
  readonly client: string;
  readonly op: Operation;
  /** Position of the invocation in the global order of history events. */
  readonly invoked: number;
  /** Position of the response, or null if the client never got one. */
  returned: number | null;
  /** For a completed `get`: the value seen, undefined meaning the key was absent. */
  output: string | undefined;
}

export type Complete = (output?: string) => void;

export class History {
  readonly records: HistoryRecord[] = [];
  /** Logical clock: the simulator is single-threaded, so event order is real-time order. */
  #clock = 0;

  /** Record an invocation; call the returned function when the response arrives. */
  invoke(client: string, op: Operation): Complete {
    const record: HistoryRecord = { client, op, invoked: this.#clock++, returned: null, output: undefined };
    this.records.push(record);
    return (output) => {
      if (record.returned !== null) throw new Error(`operation by ${client} completed twice`);
      record.returned = this.#clock++;
      record.output = output;
    };
  }
}
