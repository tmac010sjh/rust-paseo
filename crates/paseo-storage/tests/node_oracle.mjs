// Read-only Node v0.18.2 oracle. Storage IO is allowed only in a marked tempfile home.
// Run through node_oracle.rs; `vectors` emits only public, synthetic test vectors.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";

const root = process.env.PASEO_NODE_SERVER_ROOT ?? "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server";
const base = path.join(root, "dist/server/server");
const moduleAt = (name) => import(pathToFileURL(path.join(base, name)).href);
const { AgentStorage, parseStoredAgentRecord } = await moduleAt("agent/agent-storage.js");
const logger = { child() { return this; }, info() {}, warn() {}, error() {}, debug() {} };
const timestamp = "2026-12-08T00:00:00.000Z";
const request = { cwd: "/tmp/oracle", title: "storage oracle", metadata: { Z: 1, a: 2, "é": 3, "10": 4, "2": 5 }, count: 1.0 };
function digest(input) {
  return createHash("sha256").update(JSON.stringify(input, (_key, value) => {
    if (value && typeof value === "object" && !Array.isArray(value))
      return Object.fromEntries(Object.entries(value).sort(([a], [b]) => a.localeCompare(b)));
    return value;
  })).digest("hex");
}
const vectors = [
  null, [], ["agent", "request"], ["workspace", "ws_oracle"], request,
  { z: 1, a: [{ b: 1.0, A: -0.0 }], "2": "two", "10": "ten", "01": "one", "4294967295": "not-index" },
  { "_": 1, "-": 2, ".": 3, " ": 4, A: 5, a: 6, B: 7, "é": 8, "中": 9, "🙂": 10 },
  { "é": 1, "é": 2, "É": 3, "É": 4, e: 5 },
  [1e-7, 1e-6, 1e20, 1e21, 1.0, -0, 9007199254740993, 1.2345678901234567],
  { text: "中文🙂\n\t\r\u0000\u2028/\\\"", nested: { z: true, a: false } },
];
const cwds = [
  "/", "/tmp/project", "/tmp/project///", "relative/path", "C:\\", "C:\\Users\\demo\\repo", "C:/Users/demo/repo/",
  "C:relative", "\\\\server\\share\\folder", "\\\\server\\share", "\\\\server", "//", "//server/share/folder", "//server/share",
  "\\project\\folder", "/tmp/中文🙂", "a\\\\b//c/", "", ".", "..", "/..", "///tmp/project", "////", "\\\\server\\\\share\\folder",
];
const agentStore = new AgentStorage("/__isolated_oracle__/agents", logger);
const vectorOutput = {
  fingerprint_vectors: vectors.map((input) => ({ input, expected: digest(input) })),
  cwd_vectors: cwds.map((cwd) => ({ cwd, expected: path.basename(path.dirname(agentStore.buildRecordPath({ cwd, id: "vector" }))), unsafe: [".", "..", "/.."].includes(cwd) })),
  request,
};
const [mode, home] = process.argv.slice(2);
if (mode === "vectors") {
  process.stdout.write(JSON.stringify(vectorOutput, null, 2) + "\n");
  process.exit(0);
}
assert(home && path.isAbsolute(home), "explicit tempfile home is required");
assert.equal(await readFile(path.join(home, ".storage-oracle-home"), "utf8"), "isolated-storage-test\n");
const { loadPersistedConfigAsync, savePersistedConfigAsync } = await moduleAt("persisted-config.js");
const { getOrCreateServerId } = await moduleAt("server-id.js");
const { writeLocalCredential, readLocalCredential } = await moduleAt("local-credential.js");
const { loadOrCreateDaemonKeyPair } = await moduleAt("daemon-keypair.js");
const { FileBackedProjectRegistry, FileBackedWorkspaceRegistry, createPersistedProjectRecord, createPersistedWorkspaceRecord } = await moduleAt("workspace-registry.js");
const { CreationService } = await moduleAt("creation/index.js");
const { writeFile } = await import("node:fs/promises");
const agents = new AgentStorage(path.join(home, "agents"), logger);
const projects = new FileBackedProjectRegistry(path.join(home, "projects/projects.json"), logger);
const workspaces = new FileBackedWorkspaceRegistry(path.join(home, "projects/workspaces.json"), logger);
const creations = new CreationService(path.join(home, "creations"), logger);
const creationInput = (key, workspaceId) => ({ kind: "workspace", key, request, workspaceId, hasAgent: false, hasPrompt: false, exists: async () => false });
if (mode === "generate") {
  await savePersistedConfigAsync(home, { version: 1, daemon: { listen: "127.0.0.1:0", relay: { enabled: false } } });
  getOrCreateServerId(home, { env: { PASEO_SERVER_ID: "srv_oracle_temp" }, logger });
  await writeLocalCredential(home);
  await loadOrCreateDaemonKeyPair(home, logger);
  await projects.upsert(createPersistedProjectRecord({ projectId: "project_oracle", rootPath: "/tmp/oracle/project", kind: "git", displayName: "oracle", createdAt: timestamp, updatedAt: timestamp }));
  await workspaces.upsert(createPersistedWorkspaceRecord({ workspaceId: "ws_oracle", projectId: "project_oracle", cwd: "/tmp/oracle/project", kind: "local_checkout", displayName: "oracle", createdAt: timestamp, updatedAt: timestamp }));
  await agents.upsert(parseStoredAgentRecord({ id: "node-agent", provider: "pi", cwd: "/tmp/oracle/project", workspaceId: "ws_oracle", createdAt: timestamp, updatedAt: timestamp, config: { model: "synthetic-model", thinkingOptionId: "max", providerOptions: { provider: "synthetic-provider" } }, persistence: { provider: "pi", sessionId: "synthetic-session" }, labels: { purpose: "oracle" }, metadata: { nested: [1, 2, 3] }, lastStatus: "closed" }));
  await creations.create(creationInput("node-request", "ws_node"));
  await writeFile(path.join(home, "oracle.json"), JSON.stringify(vectorOutput, null, 2));
} else if (mode === "verify") {
  const config = await loadPersistedConfigAsync(home, logger);
  assert.equal(config.daemon.git.maxProcessConcurrency, 3);
  assert.equal(getOrCreateServerId(home, { env: {}, logger }), "srv_oracle_temp");
  assert(readLocalCredential(home));
  await loadOrCreateDaemonKeyPair(home, logger);
  assert.equal((await agents.get("node-agent")).title, "updated by Rust");
  assert.equal((await agents.get("rust-agent")).persistence.sessionId, "synthetic-session");
  assert.equal((await projects.get("project_oracle")).customName, "Rust project name");
  assert.equal((await workspaces.get("ws_oracle")).title, "Rust workspace title");
  const snapshot = await creations.create(creationInput("rust-request", "must-not-allocate"));
  assert.equal(snapshot.phase, "completed");
  assert.equal(snapshot.workspaceId, "ws_rust");
  const owner = await readFile(path.join(home, "creations", `${digest(["workspace", "ws_rust"])}.claim`), "utf8");
  assert.equal(owner, digest(["workspace", "rust-request"]));
} else throw new Error("unsupported oracle mode");
