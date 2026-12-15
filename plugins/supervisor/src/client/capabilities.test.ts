import { test, expect } from "bun:test";
import { selectTool } from "../../client/ownership.ts";
import { binarySource } from "../../client/distribution.ts";
import { confirmsRetry } from "../../client/discovery.ts";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

test("existing tools retain ownership without assuming compatibility or activity", () => {
  const tool = { name: "remote", sourceInfo: { source: "extension" }, parameters: {properties:{host:{}}} };
  expect(selectTool("remote","auto",[tool]).label).toContain("incompatible schema");
  expect(selectTool("remote","native",[tool]).register).toBeUndefined();
  expect(selectTool("remote","auto",[tool],[]).label).toContain("inactive");
  expect(selectTool("remote","supervisor",[tool,{name:"supervisor_remote"}]).register).toBeUndefined();
});

test("hub caches are isolated and a configured binary takes precedence", () => {
  const dir = mkdtempSync(join(tmpdir(),"supervisor-dist-"));
  try {
    const asset = "supervisor-linux-amd64";
    const upstream = binarySource({},asset,dir);
    const fork = binarySource({SUPERVISOR_RELEASE_REPO:"blyzer/omp-supervisor"},asset,dir);
    expect(upstream.target).not.toBe(fork.target);
    const local = join(dir,"blyzer-local-" + asset);
    writeFileSync(local,"");
    expect(binarySource({},asset,dir)).toEqual({target:local});
    writeFileSync(upstream.target,"");
    expect(binarySource({SUPERVISOR_BINARY:upstream.target},asset,dir)).toEqual({target:upstream.target});
    expect(()=>binarySource({SUPERVISOR_RELEASE_REPO:"../bad"},asset,dir)).toThrow();
  } finally { rmSync(dir,{recursive:true,force:true}); }
});

test("malformed, denied, offline or unsupported operations cannot authorize retries", () => {
  expect(confirmsRetry("not JSON","run")).toBe(false);
  for (const field of ["allowed","ready","idempotency_key"]) {
    const run = {allowed:true, ready:true, idempotency_key:true, [field]:false};
    expect(confirmsRetry(JSON.stringify({protocolVersion:1,operations:{run}}),"run")).toBe(false);
  }
});
