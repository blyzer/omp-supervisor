import { test, expect, beforeEach, afterEach, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

// Keyed launches and completion callbacks reach the hub only when it confirms
// support; a replayed key must not record or deliver the same job twice.
const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_BOOTSTRAP", "SUPERVISOR_CALLER_TOKEN"];
let oldEnv, home, homedirSpy;
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = mkdtempSync(join(tmpdir(), "supervisor-durable-"));
  homedirSpy = spyOn(os, "homedir").mockReturnValue(home);
  process.env.HOME = home; process.env.USERPROFILE = home;
  for (const key of envKeys.slice(2)) delete process.env[key];
  mkdirSync(join(home, ".omp", "agent"), { recursive: true });
  writeFileSync(join(home, ".omp", "agent", "supervisor-connection.json"), JSON.stringify({ url: "https://hub.example.test", token: "conn-token", caller_token: "tok-ci" }));
});
afterEach(() => {
  globalThis.fetch = originalFetch;
  homedirSpy.mockRestore();
  for (const key of envKeys) if (oldEnv[key] === undefined) delete process.env[key]; else process.env[key] = oldEnv[key];
  rmSync(home, { recursive: true, force: true });
});

const keyed = { allowed: true, ready: true, idempotency_key: true };

async function harness(hub) {
  const calls = [], entries = [], hooks = new Map();
  let tool;
  const pi = {
    on: (event, fn) => hooks.set(event, fn), getSessionName: () => "durable", registerCommand() {},
    registerTool: spec => { if (spec.name === "remote") tool = spec; },
    typebox: { Type: new Proxy({}, { get: () => (...args) => ({ args }) }) },
    getAllTools: () => [{ name: "read" }],
    pi: { settings: { getGlobalSettings: () => ({}), getProjectSettings: () => ({}) } },
    sendUserMessage() {}, sendMessage() {},
    appendEntry: (type, data) => entries.push({ type, data }),
  };
  globalThis.fetch = async (url, options = {}) => {
    if (!new URL(url).pathname.endsWith("/mcp")) return Response.json({ deliveries: [] });
    const body = JSON.parse(options.body);
    const name = body.params?.name;
    const args = body.params?.arguments ?? {};
    calls.push({ name, args });
    const out = hub(name, args);
    if (out === undefined) return Response.json({ jsonrpc: "2.0", id: body.id, result: { isError: true, content: [{ type: "text", text: `unknown tool ${name}` }] } });
    return Response.json({ jsonrpc: "2.0", id: body.id, result: { content: [{ type: "text", text: JSON.stringify(out) }] } });
  };
  supervisorAgent(pi);
  const ctx = {
    hasUI: true, cwd: "/test", isIdle: () => true,
    setTimeout: () => 0, setInterval: () => 0, clearTimer() {},
    sessionManager: { getSessionId: () => "sess-durable", getEntries: () => [] },
    ui: { notify() {}, setWidget() {} },
  };
  await hooks.get("session_start")?.({}, ctx);
  const run = params => tool.execute("call", params, undefined, undefined, ctx);
  return { calls, entries, run, launched: () => calls.filter(call => call.name === "run" || call.name === "schedule") };
}

test("an explicit key is never sent unkeyed or to a hub that does not affirm keyed launches", async () => {
  for (const capabilities of [
    undefined, // older hub: no capabilities tool
    { protocolVersion: 2, operations: { run: keyed, schedule: keyed } },
    { protocolVersion: 1, operations: { run: { ...keyed, idempotency_key: false }, schedule: { ...keyed, ready: false } } },
    { protocolVersion: 1, operations: { run: { ...keyed, allowed: false }, schedule: { ...keyed, allowed: false } } },
  ]) {
    const h = await harness(name => name === "capabilities" ? capabilities : { job_id: "sub_k", status: "running" });
    expect((await h.run({ op: "spawn", message: "task", idempotencyKey: "k1" })).isError).toBe(true);
    expect((await h.run({ op: "schedule", to: "sub_k", message: "next", idempotencyKey: "k2" })).isError).toBe(true);
    expect(h.launched()).toEqual([]);
  }
  const h = await harness(() => ({ job_id: "sub_k", status: "running" }));
  expect((await h.run({ op: "spawn", message: "task", idempotencyKey: "  " })).isError).toBe(true);
  expect(h.calls).toEqual([]);
});

test("a replayed spawn key reuses the tracked job instead of tracking it again", async () => {
  let launches = 0;
  const h = await harness((name, args) => {
    if (name === "capabilities") return { protocolVersion: 1, operations: { run: keyed, schedule: keyed } };
    if (name === "run") return launches++ === 0
      ? { job_id: "sub_r", status: "running", idempotency_key: args.idempotency_key }
      : { job_id: "sub_r", status: "running", idempotency_key: args.idempotency_key, idempotent_replay: true };
    if (name === "schedule") return { schedule_id: "sch_r", status: "pending", idempotency_key: args.idempotency_key, idempotent_replay: true };
    return {};
  });
  const first = await h.run({ op: "spawn", message: "task", name: "worker", idempotencyKey: "launch-1" });
  expect(first.isError).toBeUndefined();
  const again = await h.run({ op: "spawn", message: "task", name: "worker", idempotencyKey: "launch-1" });
  expect(again.isError).toBeUndefined();
  expect(again.content[0].text).toContain("Reused the earlier spawn");
  expect(again.details.idempotentReplay).toBe(true);
  expect(h.calls.filter(call => call.name === "run").map(call => call.args.idempotency_key)).toEqual(["launch-1", "launch-1"]);
  expect(h.entries.filter(entry => entry.data?.state === "spawned" && entry.data.jobId === "sub_r")).toHaveLength(1);
  const scheduled = await h.run({ op: "schedule", to: "sub_r", message: "next", idempotencyKey: "follow-1" });
  expect(scheduled.isError).toBeUndefined();
  expect(h.calls.find(call => call.name === "schedule").args.idempotency_key).toBe("follow-1");
});

test("a replay of a job this session never tracked is adopted once", async () => {
  const h = await harness(name => name === "capabilities"
    ? { protocolVersion: 1, operations: { run: keyed } }
    : { job_id: "sub_lost", status: "running", idempotent_replay: true, parent_session_id: "sess-durable", root_session_id: "sess-durable", parent_agent_id: "Main" });
  expect((await h.run({ op: "spawn", message: "task", idempotencyKey: "after-timeout" })).isError).toBeUndefined();
  expect(h.entries.filter(entry => entry.data?.state === "spawned" && entry.data.jobId === "sub_lost")).toHaveLength(1);
});

test("a replay from a different parent is returned without adopting its job", async () => {
  const h = await harness(name => name === "capabilities"
    ? { protocolVersion: 1, operations: { run: keyed } }
    : { job_id: "sub_other", status: "running", idempotent_replay: true, parent_session_id: "elsewhere", root_session_id: "elsewhere", parent_agent_id: "Main" });
  const result = await h.run({ op: "spawn", message: "task", idempotencyKey: "shared" });
  expect(result.details.jobId).toBe("sub_other");
  expect(result.content[0].text).toContain("without taking ownership");
  expect(h.entries.some(entry => entry.data?.state === "spawned")).toBe(false);
});

test("completion callbacks keep parent linkage and are withheld when the hub cannot honor them", async () => {
  const withTarget = await harness(name => name === "capabilities"
    ? { protocolVersion: 1, operations: { run: keyed, schedule: keyed }, completion: { notify_on_completion: true, completion_target: true } }
    : { job_id: "sub_n", status: "running" });
  expect((await withTarget.run({ op: "spawn", message: "task", notifyOnCompletion: true, parentAgentId: "agt_peer" })).isError).toBeUndefined();
  const run = withTarget.calls.find(call => call.name === "run").args;
  expect(run.notify_on_completion).toBe(true);
  expect(run.completion_target).toBe("agt_peer");
  expect(run.parent_agent_id).toBe("Main");
  expect((await withTarget.run({ op: "schedule", to: "sub_n", message: "next", notifyOnCompletion: true, parentAgentId: "hook-ci" })).isError).toBeUndefined();
  const schedule = withTarget.calls.find(call => call.name === "schedule").args;
  expect(schedule.completion_target).toBe("hook-ci");
  expect(schedule.notify_on_completion).toBe(true);

  // A hub with callbacks but no separate target field takes the target in parent_agent_id.
  const fork = await harness(name => name === "capabilities"
    ? { protocolVersion: 1, operations: { run: keyed, schedule: keyed }, completion: { notify_on_completion: true } }
    : { job_id: "sub_f", status: "running" });
  expect((await fork.run({ op: "spawn", message: "task", notifyOnCompletion: true, parentAgentId: "agt_peer" })).isError).toBe(true);
  expect(fork.launched()).toEqual([]);
  await fork.run({ op: "schedule", to: "sub_n", message: "next", notifyOnCompletion: true, parentAgentId: "agt_peer" });
  expect(fork.launched()[0].args.parent_agent_id).toBe("agt_peer");

  for (const capabilities of [undefined, { protocolVersion: 1, operations: { run: keyed }, completion: { notify_on_completion: false } }]) {
    const old = await harness(name => name === "capabilities" ? capabilities : { job_id: "sub_o", status: "running" });
    expect((await old.run({ op: "spawn", message: "task", notifyOnCompletion: true, parentAgentId: "agt_peer" })).isError).toBe(true);
    expect(old.launched()).toEqual([]);
  }
  const loose = await harness(() => ({ job_id: "sub_l", status: "running" }));
  expect((await loose.run({ op: "spawn", message: "task", notifyOnCompletion: true })).isError).toBe(true);
  expect((await loose.run({ op: "spawn", message: "task", parentAgentId: "agt_peer" })).isError).toBe(true);
  expect(loose.calls).toEqual([]);
});

test("launches without a key or callback do not probe capabilities", async () => {
  const h = await harness(() => ({ job_id: "sub_p", status: "running" }));
  await h.run({ op: "spawn", message: "task" });
  expect(h.calls.some(call => call.name === "capabilities")).toBe(false);
  const run = h.calls.find(call => call.name === "run").args;
  expect(run.idempotency_key).toBeUndefined();
  expect(run.notify_on_completion).toBeUndefined();
});
