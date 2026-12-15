import { test, expect, beforeEach, afterEach, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

// A launch carries the caller token and the calling session's own model
// policy, so the Supervisor can refuse a job this session could not run.
const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_BOOTSTRAP", "SUPERVISOR_CALLER_TOKEN"];
let oldEnv, home, homedirSpy;
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = mkdtempSync(join(tmpdir(), "supervisor-policy-"));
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

test("spawn and schedule forward the caller token, tools and the session's model policy", async () => {
  const calls = [];
  const hooks = new Map();
  let tool;
  const global = {
    modelPolicy: { mode: "enforce", models: { "anthropic/claude-a": ["high"] }, routes: { gw: "bifrost/omp-gw/" }, chainOnly: ["anthropic/claude-b"] },
    enabledModels: ["anthropic/*", "sonnet"],
  };
  const pi = {
    on: (event, fn) => hooks.set(event, fn), getSessionName: () => "policy", registerCommand() {},
    registerTool: spec => { if (spec.name === "remote") tool = spec; },
    typebox: { Type: new Proxy({}, { get: () => (...args) => ({ args }) }) },
    getAllTools: () => [{ name: "read" }],
    pi: { settings: { getGlobalSettings: () => global, getProjectSettings: () => ({}) } },
    sendUserMessage() {}, sendMessage() {}, appendEntry() {},
  };
  globalThis.fetch = async (url, options = {}) => {
    if (new URL(url).pathname.endsWith("/mcp")) {
      const body = JSON.parse(options.body);
      calls.push({ headers: options.headers, name: body.params?.name, args: body.params?.arguments ?? {} });
      const text = body.params?.name === "run" ? { job_id: "sub_p", status: "running" } : { schedule_id: "sch_p", status: "pending" };
      return Response.json({ jsonrpc: "2.0", id: body.id, result: { content: [{ type: "text", text: JSON.stringify(text) }] } });
    }
    return Response.json({ deliveries: [] });
  };
  supervisorAgent(pi);
  const ctx = {
    hasUI: true, cwd: "/test", isIdle: () => true,
    setTimeout: () => 0, setInterval: () => 0, clearTimer() {},
    sessionManager: { getSessionId: () => "sess-policy", getEntries: () => [] },
    models: { resolve: spec => (spec === "sonnet" ? { provider: "anthropic", id: "claude-sonnet-5-5" } : undefined) },
    ui: { notify() {}, setWidget() {} },
  };
  await hooks.get("session_start")?.({}, ctx);
  const res = await tool.execute("call_1", { op: "spawn", message: "task", machine: "cloud", tools: ["read"], maxCost: "2", options: { repo: "o/r" } }, undefined, undefined, ctx);
  expect(res.isError).toBeUndefined();
  const run = calls.find(call => call.name === "run");
  expect(run.headers["X-Supervisor-Caller-Token"]).toBe("tok-ci");
  expect(run.args.tools).toEqual(["read"]);
  expect(run.args.max_cost).toBe("2");
  expect(run.args.options).toEqual({ repo: "o/r" });
  expect(run.args.caller_model_policy).toEqual({
    mode: "enforce",
    models: { "anthropic/claude-a": ["high"] },
    routes: ["bifrost/omp-gw/"],
    chain_only: ["anthropic/claude-b"],
    scope: ["anthropic/*", "anthropic/claude-sonnet-5-5"],
  });
  await tool.execute("call_2", { op: "schedule", to: "sub_p", message: "next" }, undefined, undefined, ctx);
  const schedule = calls.find(call => call.name === "schedule");
  expect(schedule.args.caller_model_policy.models).toEqual({ "anthropic/claude-a": ["high"] });
});

test("keyed operations need an affirmative response for that exact operation", async () => {
  const calls = [], hooks = new Map();
  let tool, version = 2;
  supervisorAgent({
    registerTool(spec) { if (spec.name === "remote") tool = spec; },
    getAllTools: () => [], registerCommand() {}, on: (event,fn) => hooks.set(event,fn),
    typebox:{Type:new Proxy({}, { get: () => () => ({}) })},
    pi:{settings:{getGlobalSettings:()=>({supervisor:{features:{tracking:"disabled"}}})}},
  });
  const ctx = {hasUI:false, sessionManager:{getSessionId:()=>"sess"}};
  globalThis.fetch = async (_url,options) => {
    const {params,id} = JSON.parse(options.body);
    calls.push(params.name);
    const payload = params.name === "capabilities"
      ? {protocolVersion:version, operations:{run:{allowed:true, ready:true, idempotency_key:true}}}
      : {job_id:"sub_test",status:"running"};
    return Response.json({id,jsonrpc:"2.0",result:{content:[{type:"text",text:JSON.stringify(payload)}]}});
  };
  await hooks.get("session_start")({},ctx);
  const launch = (op) => tool.execute("x",{op, message:"test", to:"sub_test",idempotencyKey:"test-key"},undefined,undefined,ctx);
  expect((await launch("spawn")).isError).toBe(true);
  version = 1;
  expect((await launch("schedule")).isError).toBe(true);
  const receipt = await launch("spawn");
  expect(receipt.content[0].text).toContain("Tracking disabled");
  expect(calls).toEqual(["capabilities","capabilities","capabilities","run"]);
  await hooks.get("session_shutdown")();
});
