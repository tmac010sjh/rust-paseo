// Read-only Node v0.18.2 storage oracle. No daemon, identity creation or network API.
// The Python driver creates the only home this adapter will accept.
import fs from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import { pathToFileURL } from "node:url";
import { createHash } from "node:crypto";

function requireThat(condition) {
  if (!condition) throw new Error("oracle_contract_violation");
}

function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(Object.keys(value).sort().map(key => [key, canonical(value[key])]));
  }
  return value;
}

function select(row, fields) {
  return Object.fromEntries(fields.map(field => [field, row[field]]));
}

function ordered(rows, field) {
  return rows.sort((left, right) => left[field] < right[field] ? -1 : left[field] > right[field] ? 1 : 0);
}

async function main() {
  const args = process.argv.slice(2);
  requireThat(args.length === 4 && args[0] === "--home" && args[2] === "--node-baseline");
  const home = await fs.realpath(args[1]);
  const parent = path.dirname(home);
  requireThat(path.basename(parent).startsWith("paseo-cutover-")
    && path.dirname(parent) === await fs.realpath(os.tmpdir())
    && path.basename(home) === "load-home" && !home.split(path.sep).includes(".paseo"));
  const baseline = await fs.realpath(args[3]);
  const packageJson = JSON.parse(await fs.readFile(path.join(baseline, "server/package.json"), "utf8"));
  requireThat(packageJson.name === "@getpaseo/server" && packageJson.version === "0.18.2");
  const moduleUrl = relative => pathToFileURL(path.join(baseline, relative)).href;
  const [{ AgentStorage }, { FileBackedProjectRegistry, FileBackedWorkspaceRegistry },
    { PersistedConfigSchema }, { importPublicKey, importSecretKey }] = await Promise.all([
    import(moduleUrl("server/dist/server/server/agent/agent-storage.js")),
    import(moduleUrl("server/dist/server/server/workspace-registry.js")),
    import(moduleUrl("server/dist/server/server/persisted-config.js")),
    import(moduleUrl("relay/dist/e2ee.js")),
  ]);
  let loadErrors = 0;
  const logger = { child() { return this; }, error() { loadErrors += 1; },
    warn() {}, info() {}, debug() {}, trace() {} };
  const config = PersistedConfigSchema.parse(JSON.parse(await fs.readFile(path.join(home, "config.json"), "utf8")));
  requireThat(config.daemon.listen === "127.0.0.1:0" && config.daemon.relay.enabled === false
    && config.agents.resumeOnStartup === false && config.pluginsEnabled === false);
  const keypair = JSON.parse(await fs.readFile(path.join(home, "daemon-keypair.json"), "utf8"));
  requireThat(keypair.v === 2);
  // Do not call loadOrCreateDaemonKeyPair: it may chmod or regenerate a file.
  importPublicKey(keypair.publicKeyB64);
  importSecretKey(keypair.secretKeyB64);
  const storage = new AgentStorage(path.join(home, "agents"), logger);
  const projects = new FileBackedProjectRegistry(path.join(home, "projects/projects.json"), logger);
  const workspaces = new FileBackedWorkspaceRegistry(path.join(home, "projects/workspaces.json"), logger);
  await Promise.all([storage.initialize(), projects.initialize(), workspaces.initialize()]);
  const agents = (await storage.listAll()).map(row => ({
    id: row.id, provider: row.provider, cwd: row.cwd, workspaceId: row.workspaceId ?? null,
    lastStatus: row.lastStatus, labels: row.labels, metadata: row.metadata,
    config: row.config ?? null, archivedAt: row.archivedAt ?? null,
  }));
  const projectRows = (await projects.list()).map(row => select(row,
    ["projectId", "rootPath", "kind", "displayName", "archivedAt"]));
  const workspaceRows = (await workspaces.listAll()).map(row => select(row,
    ["workspaceId", "projectId", "cwd", "kind", "displayName", "archivedAt", "metadata"]));
  const projection = { config, agents: ordered(agents, "id"),
    projects: ordered(projectRows, "projectId"), workspaces: ordered(workspaceRows, "workspaceId") };
  return { schema_version: 1, status: "passed", baseline_version: packageJson.version,
    projection_sha256: createHash("sha256").update(JSON.stringify(canonical(projection))).digest("hex"),
    counts: { agents: agents.length, projects: projectRows.length, workspaces: workspaceRows.length },
    load_errors: loadErrors };
}

try {
  console.log(JSON.stringify(await main()));
} catch {
  // Native parser/schema errors can contain input data. Never forward them.
  console.log(JSON.stringify({ schema_version: 1, status: "failed", error_code: "node_oracle_failed" }));
  process.exitCode = 2;
}
