// From the repo root after building target/debug/paseo-daemon:
// node tests/web-permission-modes.mjs /absolute/path/to/playwright/index.mjs
// Node 24+, Chromium, Python bcrypt/Pillow. No real provider or user home.
const { chromium } = await import(process.argv[2] ?? "playwright");
import { spawn, execFileSync } from "node:child_process";
import {
  mkdtempSync,
  mkdirSync,
  readFileSync,
  writeFileSync,
  rmSync,
  existsSync,
} from "node:fs";
import { randomBytes, randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import assert from "node:assert/strict";
const root = mkdtempSync("/tmp/rp-modes-"),
  home = root + "/daemon",
  cwd = root + "/mode-check";
mkdirSync(home);
mkdirSync(cwd);
execFileSync("git", ["init", "-q", "--initial-branch=master", cwd]);
const password = randomBytes(24).toString("base64url");
const hash = execFileSync(
  "python3",
  [
    "-c",
    "import bcrypt,sys;print(bcrypt.hashpw(sys.stdin.buffer.read(),bcrypt.gensalt(4)).decode())",
  ],
  { input: password }
)
  .toString()
  .trim();
writeFileSync(
  home + "/config.json",
  JSON.stringify({
    daemon: {
      auth: { mode: "nodeCompatible", password: hash },
      relay: { enabled: false },
    },
  }),
  { mode: 0o600 }
);
for (const role of ["pi", "codex", "claude", "agy"])
  writeFileSync(
    root + "/" + role,
    readFileSync("tests/rp-3i-provider-fixture.py", "utf8")
      .replace('os.environ["RP3I_FIXTURE_ROOT"]', "__file__")
      .replace("root = Path(__file__)", "root = Path(__file__).parent"),
    { mode: 0o700 }
  );
const proc = spawn(
  process.cwd() + "/target/debug/paseo-daemon",
  [
    "--home",
    home,
    "--listen",
    "127.0.0.1:0",
    ...["pi", "codex", "claude"].flatMap((p) => [
      "--" + p + "-binary",
      root + "/" + p,
    ]),
  ],
  {
    cwd,
    env: { HOME: root, PATH: root + ":/usr/bin:/bin", PASEO_HOME: home },
    stdio: "ignore",
  }
);
let browser, page, ws;
try {
  for (let i = 0; i < 100 && !existsSync(home + "/paseo.pid"); i++)
    await sleep(50);
  const { listen } = JSON.parse(readFileSync(home + "/paseo.pid"));
  assert.match(listen, /^127\.0\.0\.1:\d+$/);
  ws = new WebSocket("ws://" + listen + "/ws", ["paseo.bearer." + password]);
  const receive = (match) =>
    new Promise((ok, fail) => {
      const t = setTimeout(() => fail(Error("RPC timeout")), 6000);
      ws.onmessage = (e) => {
        const msg = JSON.parse(e.data).message;
        if (match(msg)) {
          clearTimeout(t);
          ok(msg.payload);
        }
      };
    });
  ws.onopen = () =>
    ws.send(
      JSON.stringify({
        type: "hello",
        clientId: "modes-" + randomUUID(),
        clientType: "browser",
        protocolVersion: 1,
        auth: { kind: "password", password },
      })
    );
  await receive((m) => m?.payload?.status === "server_info");
  async function call(type, args) {
    const requestId = randomUUID();
    const result = receive((m) => m?.payload?.requestId === requestId);
    ws.send(
      JSON.stringify({ type: "session", message: { type, requestId, ...args } })
    );
    return result;
  }
  const { workspace } = await call("workspace.create.request", {
    source: { kind: "directory", path: cwd },
  });
  assert(workspace);
  const agents = {};
  for (const provider of ["codex", "claude", "antigravity"]) {
    const { agent } = await call("agent.create.request", {
      workspaceId: workspace.id,
      config: { provider, cwd, title: "Check " + provider },
    });
    assert(agent);
    agents[provider] = agent;
  }
  browser = await chromium.launch({
    executablePath: process.env.PASEO_TEST_CHROMIUM,
    headless: true,
  });
  const ctx = await browser.newContext({
    viewport: { width: 1400, height: 860 },
    locale: "en-US",
  });
  ctx.setDefaultTimeout(7000);
  const origin = "https://app.paseo.sh";
  await ctx.grantPermissions(["local-network-access"], { origin });
  await ctx.routeWebSocket("**", (s) =>
    new URL(s.url()).host === listen ? s.connectToServer() : s.close()
  );
  await ctx.route("**/*", (r) =>
    new URL(r.request().url()).origin === origin ? r.continue() : r.abort()
  );
  page = await ctx.newPage();
  const click = async (label) =>
    page.getByText(label, { exact: true }).last().click();
  await page.goto(origin, { waitUntil: "domcontentloaded", timeout: 30000 });
  await click("Direct connection");
  for (const [p, v] of [
    ["localhost", "127.0.0.1"],
    ["6767", listen.split(":")[1]],
    ["Optional", password],
  ]) {
    let el = page.getByPlaceholder(p, { exact: true });
    await el.fill(v);
    await el.press("Tab");
  }
  await click("Connect");
  await page.getByText("Select model", { exact: true }).first().waitFor();
  if (process.argv.includes("--folders")) {
    const { folders } = await import("./web-project-folders.mjs");
    await folders({ page, root, call, click });
  } else {
    await checkModes();
  }

  async function checkModes() {
    const toggle = page
      .locator('[aria-label^="Select agent mode"]')
      .filter({ visible: true })
      .first();
    async function select(re) {
      await toggle.click();
      const option = page.getByText(re).filter({ visible: true }).last();
      await option.click();
      await page.waitForFunction(
        (pattern) =>
          Array.from(
            document.querySelectorAll('[aria-label^="Select agent mode"]')
          ).some(
            (el) =>
              el.getClientRects().length &&
              new RegExp(pattern, "i").test(el.getAttribute("aria-label"))
          ),
        re.source.slice(1, -1),
        { timeout: 5000 }
      );
    }
    await click("Select model");
    await click("codex");
    await page
      .getByText(/fixture-mode-check/i)
      .first()
      .click();
    await select(/^Full access$/i);
    assert.match(await toggle.getAttribute("aria-label"), /full access/i);
    await click("master");
    for (const [provider, steps] of [
      [
        "codex",
        [
          [/^Auto.review$/i, "auto-review"],
          [/^Full access$/i, "full-access"],
          [/^Default permissions$/i, "auto"],
        ],
      ],
      [
        "claude",
        [
          [/^Auto mode$/i, "auto"],
          [/^Bypass$/i, "bypassPermissions"],
          [/^Plan mode$/i, "plan"],
        ],
      ],
      [
        "antigravity",
        [
          [/^Accept edits$/i, "acceptEdits"],
          [/^Bypass permissions$/i, "bypassPermissions"],
          [/^Plan$/i, "plan"],
        ],
      ],
    ]) {
      await page
        .locator('[aria-label="Check ' + provider + '"]')
        .first()
        .click();
      await sleep(350);
      for (const [label, mode] of steps) {
        await select(label);
        let stored;
        for (let attempt = 0; attempt < 30; attempt++) {
          stored = (
            await call("fetch_agent_request", { agentId: agents[provider].id })
          ).agent.currentModeId;
          if (stored === mode) break;
          await sleep(100);
        }
        assert.equal(stored, mode);
        if (mode === "full-access") {
          const png = root + "/selection.png";
          await page.screenshot({
            path: png,
            mask: [
              page.locator("input,textarea"),
              page.getByText(new RegExp("^srv_|^/tmp/")),
            ],
          });
          execFileSync("python3", [
            "-c",
            'from PIL import Image; import sys; im=Image.open(sys.argv[1]); im.thumbnail((1440,1440)); im.save("target/web-permission-modes.webp", quality=72)',
            png,
          ]);
        }
        console.log("PASS", provider, mode);
      }
    }
  }
} finally {
  ws?.close();
  await browser?.close();
  if (proc.exitCode === null && proc.signalCode === null) {
    const done = new Promise((resolve) => proc.once("exit", resolve));
    proc.kill("SIGTERM");
    await done;
  }
  rmSync(root, { recursive: true, force: true });
}
