// Records the Quorum dashboard while the leader is killed, restarted, then handed off gracefully.
// Usage (needs the 5-node cluster from scripts/cluster.sh and the dashboard on :4173):
//   PW_FROM=/path/to/a/project/with/@playwright/test/package.json node scripts/record-demo.mjs /tmp/frames
// then build the GIF:
//   ffmpeg -framerate "$(cat /tmp/frames/fps)" -i /tmp/frames/f_%04d.jpg -vf "fps=10,crop=1280:600:0:0,scale=1000:-1,split[a][b];[a]palettegen=max_colors=96[p];[b][p]paletteuse" docs/img/failover.gif
import { createRequire } from "node:module";
import { execSync, spawn } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";
const require = createRequire(process.env.PW_FROM);
const { chromium } = require("@playwright/test");

const Q = process.env.HOME + "/PycharmProjects/quorum";
const env = { ...process.env, QUORUM_PEERS: [1, 2, 3, 4, 5].map((i) => `n${i}=127.0.0.1:${7000 + i}`).join(",") };
const sh = (c) => execSync(c, { cwd: Q, env, encoding: "utf8" });
const leader = () => sh("bin/quorumctl status").split("\n").find((l) => l.includes("leader")).trim().split(/\s+/)[0];
const out = process.argv[2];
mkdirSync(out, { recursive: true });

const browser = await chromium.launch({ channel: "chrome" });
const page = await browser.newPage({ viewport: { width: 1280, height: 720 } });
await page.goto("http://localhost:4173/");
await page.waitForTimeout(2500);
// Steady write load from a client.
const load = spawn("bash", ["-c", "i=0; while true; do bin/quorumctl put k$((i%50)) v$i >/dev/null 2>&1; i=$((i+1)); done"], { cwd: Q, env });
let done = false, n = 0;
const t0 = Date.now();
const cap = (async () => {
  while (!done) writeFileSync(`${out}/f_${String(n++).padStart(4, "0")}.jpg`, await page.screenshot({ type: "jpeg", quality: 85 }));
})();
const at = (s) => new Promise((r) => setTimeout(r, Math.max(0, t0 + s * 1000 - Date.now())));
await at(3); const killed = leader(); sh(`scripts/cluster.sh kill ${killed.slice(1)}`); console.log("killed", killed);
await at(7); sh(`scripts/cluster.sh restart ${killed.slice(1)}`); console.log("restarted", killed);
await at(10.5); console.log("transfer:", sh("bin/quorumctl transfer").trim());
await at(14.5);
done = true; await cap; load.kill();
writeFileSync(`${out}/fps`, String(n / ((Date.now() - t0) / 1000)));
await browser.close();
