import { useEffect, useMemo, useRef, useState } from "react";
import {
  currentLeader, diffEvents, health, replicationLag,
  type ClusterEvent, type NodeStatus, type Sample,
} from "./cluster";

const DEFAULT_ENDPOINTS = [1, 2, 3, 4, 5].map((i) => `http://127.0.0.1:${8000 + i}`).join(",");
const HISTORY = 120; // samples kept for the chart (60 s at 500 ms)

async function fetchStatus(url: string): Promise<NodeStatus | null> {
  try {
    const ctl = new AbortController();
    const t = setTimeout(() => ctl.abort(), 400);
    const r = await fetch(`${url}/status`, { signal: ctl.signal });
    clearTimeout(t);
    return r.ok ? ((await r.json()) as NodeStatus) : null;
  } catch {
    return null;
  }
}

function useCluster(endpoints: string[]) {
  const [samples, setSamples] = useState<Sample[]>([]);
  const [events, setEvents] = useState<ClusterEvent[]>([]);
  const last = useRef<Sample | null>(null);
  useEffect(() => {
    let alive = true;
    const tick = async () => {
      const results = await Promise.all(endpoints.map(fetchStatus));
      if (!alive) return;
      const nodes: Sample["nodes"] = {};
      results.forEach((st, i) => (nodes[st?.id ?? `#${i + 1}`] = st));
      // Keep a stable id for endpoints that are down.
      endpoints.forEach((_, i) => {
        const prevId = last.current && Object.keys(last.current.nodes)[i];
        if (!results[i] && prevId && !(prevId in nodes)) {
          nodes[prevId] = null;
          delete nodes[`#${i + 1}`];
        }
      });
      const s: Sample = { at: Date.now(), nodes };
      const ev = diffEvents(last.current, s);
      last.current = s;
      setSamples((xs) => [...xs.slice(-(HISTORY - 1)), s]);
      if (ev.length) setEvents((xs) => [...ev.reverse(), ...xs].slice(0, 50));
    };
    tick();
    const h = setInterval(tick, 500);
    return () => {
      alive = false;
      clearInterval(h);
    };
  }, [endpoints.join(",")]);
  return { samples, events };
}

function RoleBadge({ role }: { role: string }) {
  return <span className={`badge badge-${role}`}>{role}</span>;
}

function NodeCard({ id, st, lag, endpoint }: { id: string; st: NodeStatus | null; lag?: number; endpoint: string }) {
  if (!st) {
    return (
      <div className="card down">
        <div className="card-head"><b>{id}</b><span className="badge badge-down">down</span></div>
        <div className="muted">{endpoint}</div>
      </div>
    );
  }
  return (
    <div className={`card ${st.role}`}>
      <div className="card-head"><b>{st.id}</b><RoleBadge role={st.role} /></div>
      <dl>
        <dt>term</dt><dd>{st.term}</dd>
        <dt>commit</dt><dd>{st.commit_index}</dd>
        <dt>applied</dt><dd>{st.applied_index}</dd>
        <dt>last log</dt><dd>{st.last_log_index}</dd>
        <dt>snapshot</dt><dd>{st.snapshot_index}</dd>
        <dt>keys</dt><dd>{st.keys}</dd>
        {lag !== undefined && (<><dt>lag</dt><dd className={lag > 100 ? "warn" : ""}>{lag} entries</dd></>)}
      </dl>
      <div className="muted">{endpoint}</div>
    </div>
  );
}

const COLORS = ["#4f8cff", "#2bb673", "#f5a623", "#e5534b", "#a371f7", "#39c5cf", "#d4a72c"];

/** Commit index of every node over time. Gaps are periods a node was down. */
function CommitChart({ samples }: { samples: Sample[] }) {
  const ids = useMemo(() => [...new Set(samples.flatMap((s) => Object.keys(s.nodes)))].sort(), [samples]);
  if (samples.length < 2) return <div className="muted">collecting samples…</div>;
  const W = 720, H = 180, P = 28;
  const t0 = samples[0].at, t1 = samples[samples.length - 1].at;
  const vals = samples.flatMap((s) => Object.values(s.nodes).flatMap((n) => (n ? [n.commit_index] : [])));
  if (!vals.length) return <div className="muted">no nodes reachable</div>;
  const lo = Math.min(...vals), hi = Math.max(lo + 1, ...vals);
  const x = (t: number) => P + ((t - t0) / Math.max(1, t1 - t0)) * (W - 2 * P);
  const y = (v: number) => H - P - ((v - lo) / (hi - lo)) * (H - 2 * P);
  // Vertical markers where the leader changed.
  const marks: number[] = [];
  for (let i = 1; i < samples.length; i++) {
    const a = currentLeader(samples[i - 1]), b = currentLeader(samples[i]);
    if (b && (!a || a.id !== b.id)) marks.push(samples[i].at);
  }
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="chart" role="img" aria-label="commit index over time">
      <line x1={P} y1={H - P} x2={W - P} y2={H - P} className="axis" />
      <text x={P} y={H - 8} className="tick">-{Math.round((t1 - t0) / 1000)}s</text>
      <text x={W - P} y={H - 8} className="tick" textAnchor="end">now</text>
      <text x={P - 4} y={y(hi) + 4} className="tick" textAnchor="end">{hi}</text>
      <text x={P - 4} y={y(lo) + 4} className="tick" textAnchor="end">{lo}</text>
      {marks.map((m) => <line key={m} x1={x(m)} x2={x(m)} y1={P} y2={H - P} className="mark" />)}
      {ids.map((id, k) => {
        const segs: string[] = [];
        let cur = "";
        for (const s of samples) {
          const n = s.nodes[id];
          if (n) cur += `${cur ? "L" : "M"}${x(s.at).toFixed(1)},${y(n.commit_index).toFixed(1)}`;
          else if (cur) { segs.push(cur); cur = ""; }
        }
        if (cur) segs.push(cur);
        return segs.map((d, j) => <path key={`${id}-${j}`} d={d} stroke={COLORS[k % COLORS.length]} className="line" />);
      })}
      {ids.map((id, k) => (
        <text key={id} x={W - P - 48 * (ids.length - k)} y={16} style={{ fill: COLORS[k % COLORS.length] }} className="legend">{id}</text>
      ))}
    </svg>
  );
}

function Console({ leaderUrl }: { leaderUrl: string | null }) {
  const [key, setKey] = useState("greeting");
  const [value, setValue] = useState("hello");
  const [out, setOut] = useState("");
  const run = async (method: "GET" | "PUT" | "DELETE") => {
    if (!leaderUrl) return setOut("no leader right now");
    const t0 = performance.now();
    try {
      const r = await fetch(`${leaderUrl}/kv/${encodeURIComponent(key)}`, {
        method, headers: { "Content-Type": "application/json" },
        body: method === "PUT" ? JSON.stringify({ value }) : undefined,
      });
      setOut(`${method} ${r.status} in ${(performance.now() - t0).toFixed(1)} ms: ${await r.text()}`);
    } catch (e) {
      setOut(String(e));
    }
  };
  return (
    <div className="console">
      <input value={key} onChange={(e) => setKey(e.target.value)} placeholder="key" aria-label="key" />
      <input value={value} onChange={(e) => setValue(e.target.value)} placeholder="value" aria-label="value" />
      <button onClick={() => run("PUT")}>put</button>
      <button onClick={() => run("GET")}>get</button>
      <button onClick={() => run("DELETE")}>delete</button>
      <pre>{out || "requests go to the current leader; reads are linearizable (ReadIndex)"}</pre>
    </div>
  );
}

export default function App() {
  const [endpointText, setEndpointText] = useState(() => localStorage.getItem("quorum.endpoints") ?? DEFAULT_ENDPOINTS);
  const endpoints = useMemo(() => endpointText.split(",").map((s) => s.trim()).filter(Boolean), [endpointText]);
  useEffect(() => localStorage.setItem("quorum.endpoints", endpointText), [endpointText]);
  const { samples, events } = useCluster(endpoints);
  const latest = samples[samples.length - 1];
  const leader = latest ? currentLeader(latest) : null;
  const lag = latest ? replicationLag(latest) : {};
  const h = latest ? health(latest) : null;
  const idToUrl: Record<string, string> = {};
  if (latest) Object.keys(latest.nodes).forEach((id, i) => (idToUrl[id] = endpoints[i]));

  return (
    <main>
      <header>
        <h1>Quorum</h1>
        <span className="muted">Raft key-value store</span>
        {h && (
          <span className={`pill ${h.hasQuorum ? "ok" : "bad"}`}>
            {h.up}/{h.total} up · {h.hasQuorum ? "quorum" : "NO QUORUM"}
          </span>
        )}
        {leader && <span className="pill">leader {leader.id} · term {leader.term}</span>}
      </header>
      <label className="endpoints">
        endpoints <input value={endpointText} onChange={(e) => setEndpointText(e.target.value)} />
      </label>
      <section className="grid">
        {latest && Object.entries(latest.nodes).map(([id, st]) => (
          <NodeCard key={id} id={id} st={st} lag={lag[id]} endpoint={idToUrl[id]} />
        ))}
      </section>
      <section className="row">
        <div className="panel grow">
          <h2>Commit index</h2>
          <CommitChart samples={samples} />
        </div>
        <div className="panel events">
          <h2>Events</h2>
          <ul>
            {events.map((e, i) => (
              <li key={i} className={`ev-${e.kind}`}>
                <span className="muted">{new Date(e.at).toLocaleTimeString()}</span> {e.text}
              </li>
            ))}
            {!events.length && <li className="muted">none yet — try scripts/cluster.sh kill 2</li>}
          </ul>
        </div>
      </section>
      <section className="panel">
        <h2>Console</h2>
        <Console leaderUrl={leader ? idToUrl[leader.id] ?? null : null} />
      </section>
    </main>
  );
}
