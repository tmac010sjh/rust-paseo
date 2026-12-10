#!/usr/bin/env node
// Oracle only: import the installed v0.18.2 schema without modifying its tree.
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";

try {
  const root = path.resolve(process.argv[2]);
  const cliPackage = JSON.parse(fs.readFileSync(path.join(root, "package.json"), "utf8"));
  const protocolPackage = JSON.parse(fs.readFileSync(
    path.join(root, "node_modules/@getpaseo/protocol/package.json"), "utf8"));
  if (cliPackage.version !== "0.18.2" || protocolPackage.version !== "0.18.2") {
    throw new Error("baseline_version_mismatch");
  }
  const require = createRequire(path.join(root, "package.json"));
  const { SessionInboundMessageSchema, WSOutboundMessageSchema } = await import(
    pathToFileURL(require.resolve("@getpaseo/protocol/messages")).href);
  const outbound = process.argv.includes("--outbound");
  for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
    if (!line.trim()) continue;
    // Outbound mode decodes the actual text frame emitted by Local or the
    // decrypted relay frame, including the session envelope.
    const { id, message, wire } = JSON.parse(line);
    const value = outbound ? JSON.parse(wire) : message;
    const parsed = (outbound ? WSOutboundMessageSchema : SessionInboundMessageSchema).safeParse(value);
    const result = { id, accepted: parsed.success };
    if (parsed.success) result.normalized = parsed.data;
    process.stdout.write(`${JSON.stringify(result)}\n`);
  }
} catch {
  // Fixed error code: no filesystem, runtime environment or schema payload dump.
  process.stderr.write("node_oracle_failed\n");
  process.exitCode = 1;
}
