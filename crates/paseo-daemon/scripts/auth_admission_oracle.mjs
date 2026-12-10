import { createRequire } from "node:module";

const serverEntry = process.env.PASEO_NODE_SERVER_ENTRY ??
  "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server/dist/server/server/session-admission-auth.js";
const { resolveSessionAdmission } = await import(`file://${serverEntry}`);
const require = createRequire(`file://${serverEntry}`);
const bcrypt = require("bcryptjs");
const password = "synthetic-password";
const localToken = "A".repeat(43);
const hash = await bcrypt.hash(password, 4);

const cases = [
  ["undefined-hash-no-auth", { credential: undefined, passwordHash: undefined }],
  ["empty-hash-no-auth", { credential: undefined, passwordHash: "" }],
  ["null-hash-password-auth", { credential: { kind: "password", password }, passwordHash: null }],
  ["hash-no-auth", { credential: undefined, passwordHash: hash }],
  ["hash-falsy-auth-value", { credential: "", passwordHash: hash }],
  ["local-correct", { credential: { kind: "localCredential", token: localToken }, localCredential: localToken, passwordHash: hash }],
  ["local-wrong", { credential: { kind: "localCredential", token: "B".repeat(43) }, localCredential: localToken, passwordHash: hash }],
  ["local-not-configured", { credential: { kind: "localCredential", token: localToken }, localCredential: null, passwordHash: hash }],
  ["password-correct", { credential: { kind: "password", password }, passwordHash: hash }],
  ["password-wrong", { credential: { kind: "password", password: "wrong" }, passwordHash: hash }],
  ["password-empty", { credential: { kind: "password", password: "" }, passwordHash: hash }],
  ["bad-hash-password", { credential: { kind: "password", password }, passwordHash: "not-a-bcrypt-hash" }],
];

const results = [];
for (const [name, input] of cases) {
  try {
    const result = await resolveSessionAdmission(input);
    results.push({ case: name, result: result.rejection ?? "admitted" });
  } catch (error) {
    results.push({ case: name, result: "error", error: error?.name ?? "Error" });
  }
}
console.log(JSON.stringify({ baseline: "@getpaseo/server v0.18.2", cases: results }, null, 2));
