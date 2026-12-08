// Pure cluster-state logic, kept separate from React so it is unit-tested.

export type Role = "leader" | "follower" | "candidate" | "pre-candidate";

export interface NodeStatus {
  id: string;
  role: Role;
  term: number;
  leader: string;
  voted_for: string;
  commit_index: number;
  applied_index: number;
  last_log_index: number;
  snapshot_index: number;
  peers: string[];
  match_index?: Record<string, number>;
  elections_started: number;
  leader_changes: number;
  keys: number;
}

/** One poll of every endpoint. `null` means the node did not answer. */
export type Sample = { at: number; nodes: Record<string, NodeStatus | null> };

export type ClusterEvent = {
  at: number;
  kind: "leader" | "term" | "down" | "up" | "split";
  text: string;
};

/** The leader is the node claiming leadership in the highest term. */
export function currentLeader(s: Sample): NodeStatus | null {
  let best: NodeStatus | null = null;
  for (const n of Object.values(s.nodes)) {
    if (n && n.role === "leader" && (!best || n.term > best.term)) best = n;
  }
  return best;
}

/** How far each follower's log trails the leader, from the leader's matchIndex. */
export function replicationLag(s: Sample): Record<string, number> {
  const l = currentLeader(s);
  if (!l || !l.match_index) return {};
  const out: Record<string, number> = {};
  for (const [id, m] of Object.entries(l.match_index)) {
    if (id !== l.id) out[id] = Math.max(0, l.last_log_index - m);
  }
  return out;
}

/** True if two live nodes both think they lead the same term (must never happen). */
export function splitBrain(s: Sample): boolean {
  const byTerm = new Map<number, number>();
  for (const n of Object.values(s.nodes)) {
    if (n && n.role === "leader") byTerm.set(n.term, (byTerm.get(n.term) ?? 0) + 1);
  }
  return [...byTerm.values()].some((c) => c > 1);
}

/** Events implied by the change from `prev` to `next`. */
export function diffEvents(prev: Sample | null, next: Sample): ClusterEvent[] {
  const ev: ClusterEvent[] = [];
  if (!prev) return ev;
  for (const [id, n] of Object.entries(next.nodes)) {
    const p = prev.nodes[id];
    if (p && !n) ev.push({ at: next.at, kind: "down", text: `${id} stopped responding` });
    if (!p && n && id in prev.nodes) ev.push({ at: next.at, kind: "up", text: `${id} is back (term ${n.term})` });
  }
  const pl = currentLeader(prev);
  const nl = currentLeader(next);
  if (nl && (!pl || pl.id !== nl.id || pl.term !== nl.term)) {
    ev.push({ at: next.at, kind: "leader", text: `${nl.id} elected leader for term ${nl.term}` });
  } else if (!nl && pl) {
    ev.push({ at: next.at, kind: "leader", text: `no leader (was ${pl.id})` });
  }
  if (splitBrain(next)) ev.push({ at: next.at, kind: "split", text: "two leaders in one term!" });
  return ev;
}

/**
 * Name each endpoint's node, in endpoint order. A node that is down keeps
 * the id it last reported from that endpoint (`known`, updated in place),
 * so the UI shows "n3 down" instead of an anonymous slot.
 */
export function labelNodes(results: (NodeStatus | null)[], known: (string | undefined)[]): Sample["nodes"] {
  const nodes: Sample["nodes"] = {};
  results.forEach((st, i) => {
    if (st) known[i] = st.id;
    nodes[st?.id ?? known[i] ?? `#${i + 1}`] = st;
  });
  return nodes;
}

export function quorumSize(clusterSize: number): number {
  return Math.floor(clusterSize / 2) + 1;
}

/** Number of nodes up, and whether that is enough to make progress. */
export function health(s: Sample): { up: number; total: number; hasQuorum: boolean } {
  const total = Object.keys(s.nodes).length;
  const up = Object.values(s.nodes).filter(Boolean).length;
  return { up, total, hasQuorum: up >= quorumSize(total) };
}
