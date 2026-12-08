import { describe, expect, it } from "vitest";
import { currentLeader, diffEvents, health, labelNodes, replicationLag, splitBrain, type NodeStatus, type Sample } from "./cluster";

function node(id: string, role: NodeStatus["role"], term: number, extra: Partial<NodeStatus> = {}): NodeStatus {
  return {
    id, role, term, leader: role === "leader" ? id : "", voted_for: "", commit_index: 10, applied_index: 10,
    last_log_index: 10, snapshot_index: 0, peers: ["n1", "n2", "n3"], elections_started: 0, leader_changes: 0, keys: 0,
    ...extra,
  };
}

const sample = (nodes: Sample["nodes"], at = 0): Sample => ({ at, nodes });

describe("labelNodes", () => {
  it("keeps a down node's name across many polls, in endpoint order", () => {
    const known: (string | undefined)[] = [];
    const up = [node("n1", "follower", 1), node("n2", "follower", 1), node("n3", "leader", 1)];
    expect(Object.keys(labelNodes(up, known))).toEqual(["n1", "n2", "n3"]);
    for (let poll = 0; poll < 3; poll++) {
      const s = labelNodes([up[0], up[1], null], known);
      expect(Object.keys(s)).toEqual(["n1", "n2", "n3"]); // not "#3", and not reordered
      expect(s.n3).toBeNull();
    }
    expect(Object.keys(labelNodes([null, up[1], up[2]], []))).toEqual(["#1", "n2", "n3"]); // never seen: a slot
  });
});

describe("cluster state", () => {
  it("picks the leader with the highest term", () => {
    const s = sample({ n1: node("n1", "leader", 2), n2: node("n2", "leader", 3), n3: node("n3", "follower", 3) });
    expect(currentLeader(s)?.id).toBe("n2");
    expect(splitBrain(s)).toBe(false);
  });

  it("flags two leaders in the same term", () => {
    expect(splitBrain(sample({ n1: node("n1", "leader", 4), n2: node("n2", "leader", 4), n3: null }))).toBe(true);
  });

  it("computes follower lag from matchIndex", () => {
    const l = node("n1", "leader", 1, { last_log_index: 100, match_index: { n1: 100, n2: 97, n3: 40 } });
    expect(replicationLag(sample({ n1: l, n2: node("n2", "follower", 1), n3: node("n3", "follower", 1) }))).toEqual({ n2: 3, n3: 60 });
  });

  it("reports quorum loss", () => {
    expect(health(sample({ n1: node("n1", "follower", 1), n2: null, n3: null }))).toEqual({ up: 1, total: 3, hasQuorum: false });
    expect(health(sample({ n1: node("n1", "leader", 1), n2: node("n2", "follower", 1), n3: null })).hasQuorum).toBe(true);
  });

  it("emits leader change and node down/up events", () => {
    const a = sample({ n1: node("n1", "leader", 1), n2: node("n2", "follower", 1), n3: node("n3", "follower", 1) }, 1);
    const b = sample({ n1: null, n2: node("n2", "leader", 2), n3: node("n3", "follower", 2) }, 2);
    const c = sample({ n1: node("n1", "follower", 2), n2: node("n2", "leader", 2), n3: node("n3", "follower", 2) }, 3);
    const ev1 = diffEvents(a, b).map((e) => e.kind);
    expect(ev1).toContain("down");
    expect(ev1).toContain("leader");
    expect(diffEvents(b, c).map((e) => e.kind)).toEqual(["up"]);
  });
});
