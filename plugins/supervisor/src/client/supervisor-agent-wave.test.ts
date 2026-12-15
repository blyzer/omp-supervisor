import { test, expect, beforeEach, afterEach, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import { join } from "node:path";
import supervisorAgent from "./supervisor-agent.extension.js";

// `remote` spawn with `wave`: members of one wave in a session deliver together once the
// last settles, in spawn order. Hook mode passes the wave to omp as deliveryGroup; external,
// agent, job and fallback mode hold the delivery in the plugin tracker. Agent
// (ctx.startAgent) and job (ctx.startAsyncJob) mode runs also cover the transcript, failures,
// and a cancel versus the session ending.
const originalFetch = globalThis.fetch;
const envKeys = ["HOME", "USERPROFILE", "SUPERVISOR_URL", "SUPERVISOR_TOKEN", "SUPERVISOR_AGENT_FORCE", "SUPERVISOR_MACHINE", "SUPERVISOR_MCP_URL", "SUPERVISOR_BOOTSTRAP"];
let oldEnv, home, homedirSpy;
beforeEach(() => {
  oldEnv = Object.fromEntries(envKeys.map(key => [key, process.env[key]]));
  home = mkdtempSync(join(tmpdir(), "supervisor-wave-"));
  homedirSpy = spyOn(os, "homedir").mockReturnValue(home);
  process.env.HOME = home; process.env.USERPROFILE = home;
  for (const key of envKeys.slice(2)) delete process.env[key];
  mkdirSync(join(home, ".omp", "agent"), { recursive: true });
  writeFileSync(join(home, ".omp", "agent", "supervisor-connection.json"), JSON.stringify({ url: "https://hub.example.test", token: "conn-token" }));
});
afterEach(() => {
  globalThis.fetch = originalFetch;
  homedirSpy.mockRestore();
  for (const key of envKeys) if (oldEnv[key] === undefined) delete process.env[key]; else process.env[key] = oldEnv[key];
  rmSync(home, { recursive: true, force: true });
});

const mcpText = (id, value) => Response.json({ jsonrpc: "2.0", id, result: { content: [{ type: "text", text: JSON.stringify(value) }] } });
const terminal = status => !["running", "queued", "pending", "starting"].includes(status);

function harness(how, entries = []) {
  const retries = new Map(), recoveries = new Map(), deadlines = new Map();
  const hooks = new Map(), timers = new Map(), sent = [], registered = [], completions = [], runs = [], replies = [], cancels = [], steers = [];
  const status = new Map(), reports = new Map(), events = new Map(), gates = new Map(), continuations = new Map();
  let next = 0, tool;
  const ctx = {
    hasUI: true, cwd: "/test", isIdle: () => true,
    sessionManager: { getSessionId: () => "sess-wave", getEntries: () => entries },
    ui: { notify() {}, setWidget() {} },
    setTimeout: (fn, delay) => { const id = ++next; timers.set(id, { fn, delay }); return id; },
    setInterval: (fn, delay) => { const id = ++next; timers.set(id, { fn, delay, interval: true }); return id; },
    clearTimer: id => timers.delete(id),
  };
  if (how === "hook") ctx.asyncJobs = { register: (label, run, options) => { registered.push({ label, options }); return `bg_${registered.length}`; } };
  if (how === "external") {
    ctx.agents = {
      registerExternal: spec => { registered.push(spec); return { id: `ext_${spec.execution.jobId}`, update() {}, complete: result => completions.push({ jobId: spec.execution.jobId, ...result }) }; },
    };
  }
  // ctx.startAgent and ctx.startAsyncJob start the run at once; abort(true) ends the session, abort(false) cancels.
  const startRun = run => {
    const controller = new AbortController();
    let shutdown = false;
    const entry = { appended: [], abort: atShutdown => { shutdown = atShutdown; controller.abort(); } };
    entry.result = run({
      signal: controller.signal, isShutdown: () => shutdown, setActivity() {}, reportProgress: async () => {},
      append: messages => entry.appended.push(...[messages].flat()),
    }).then(text => ({ text }), error => ({ error: error.message }));
    runs.push(entry);
  };
  if (how === "agent") ctx.startAgent = async (spec, run) => { registered.push(spec); startRun(run); return { id: `agt_${spec.name}`, jobId: `bg_${runs.length}`, close: async () => {} }; };
  if (how === "job") ctx.startAsyncJob = (label, run, options) => { registered.push({ label, options }); startRun(run); return `bg_${runs.length}`; };
  const pi = {
    on: (event, fn) => hooks.set(event, fn), getSessionName: () => "smoke",
    registerCommand() {},
    registerTool: spec => { tool = spec; },
    typebox: { Type: new Proxy({}, { get: () => (...args) => ({ args }) }) },
    getAllTools: () => [{ name: "read" }],
    pi: { settings: { getGlobalSettings: () => ({}), getProjectSettings: () => ({}) } },
    sendUserMessage() {}, sendMessage: (message, options) => sent.push({ message, options }),
    appendEntry: (customType, data) => entries.push({ type: "custom", customType, data }),
  };
  globalThis.fetch = async (url, options = {}) => {
    const u = new URL(url);
    if (u.pathname.endsWith("/register")) return Response.json({ agent_id: "agt_wave", agent_token: "wave-session" });
    if (u.pathname.endsWith("/inbox")) return Response.json({ deliveries: [] });
    if (u.pathname.endsWith("/mcp")) {
      const body = JSON.parse(options.body);
      const name = body.params?.name, args = body.params?.arguments ?? {};
      if (name === "run") {
        // The spawn title is the capitalized display name: "a" becomes "A".
        const jobId = `sub_${args.title.toLowerCase()}`;
        if (!status.has(jobId)) status.set(jobId, "running");
        return mcpText(body.id, { job_id: jobId, machine: "box-a", status: "running" });
      }
      if (name === "events") {
        await gates.get(args.job_id);
        const s = status.get(args.job_id), list = events.get(args.job_id) ?? [];
        return mcpText(body.id, { from_cursor: args.after, next_cursor: Math.max(args.after, list.length), events: list.slice(args.after).map(event => ({ event })), status: s, retry_state: retries.get(args.job_id), quota_recoveries: recoveries.get(args.job_id), deadline: deadlines.get(args.job_id), stream_closed: terminal(s), has_more: false });
      }
      if (name === "result") return mcpText(body.id, { status: status.get(args.job_id), machine: "box-a", report: reports.get(args.job_id) ?? `report of ${args.job_id}` });
      if (name === "message" || name === "steer") {
        steers.push({ name, ...args });
        const next = continuations.get(args.job_id);
        return mcpText(body.id, next ? { job_id: next, continued: true, continued_job_id: args.job_id } : { job_id: args.job_id });
      }
      if (name === "cancel") {
        cancels.push(args.job_id);
        status.set(args.job_id, "canceled");
        return mcpText(body.id, { job_id: args.job_id, status: "canceled" });
      }
      if (body.method === "tools/list") return Response.json({ jsonrpc: "2.0", id: body.id, result: { tools: [] } });
    }
    return Response.json({ ok: true });
  };
  supervisorAgent(pi);
  const spawn = async (name, wave) => {
    const res = await tool.execute(`call_${name}`, { op: "spawn", message: `task ${name}`, name, ...(wave === undefined ? {} : { wave }) }, undefined, undefined, ctx);
    expect(res.isError).toBeUndefined();
    replies.push(res.content[0].text);
    return `sub_${name}`;
  };
  const pump = async () => {
    for (let i = 0; i < 5; i++) {
      for (const timer of [...timers.values()]) if (timer.interval && timer.delay === 2000) timer.fn();
      for (let j = 0; j < 10; j++) await new Promise(resolve => setTimeout(resolve, 0));
    }
  };
  return {
    sent, registered, completions, status, reports, entries, spawn, pump, runs, replies, cancels, events, gates, steers, continuations, startRun,
    retries, recoveries, deadlines,
    finish: async (jobId, final = "done") => { status.set(jobId, final); await pump(); },
    cancel: jobId => tool.execute("call_cancel", { op: "cancel", to: jobId }, undefined, undefined, ctx),
    start: () => hooks.get("session_start")({}, ctx),
    stop: () => hooks.get("session_shutdown")(),
  };
}

const ids = message => message.details.jobs ? message.details.jobs.map(job => job.jobId) : [message.details.jobId];

test("hook mode hands the wave to omp as deliveryGroup and leaves other jobs unchanged", async () => {
  const h = harness("hook");
  try {
    await h.start();
    await h.spawn("a", "w1");
    await h.spawn("b", "w1");
    await h.spawn("c");
    await h.spawn("d", "  ");
    expect(h.registered.map(entry => entry.options.deliveryGroup)).toEqual(["w1", "w1", undefined, undefined]);
    expect(Object.keys(h.registered[2].options)).toEqual(["intent"]);
    expect(Object.keys(h.registered[3].options)).toEqual(["intent"]);
  } finally { await h.stop(); }
});

test("a waiting worker wakes the parent once without releasing its wave", async () => {
  const h = harness("fallback");
  try {
    await h.start();
    await h.spawn("a", "pair");
    await h.spawn("b", "pair");
    h.retries.set("sub_a", { startedAtMs: Date.now(), delayMs: 300000, errorMessage: "429 private provider details" });
    await h.pump();
    await h.pump();
    await h.finish("sub_b");
    expect(h.sent).toHaveLength(1);
    expect(h.sent[0].message.content).toContain("sub_a");
    expect(h.sent[0].message.content).toContain("rate limited");
    expect(h.sent[0].message.content).not.toContain("private provider details");
    expect(h.sent[0].options.triggerTurn).toBe(true);
    await h.finish("sub_a");
    expect(ids(h.sent[1].message)).toEqual(["sub_a", "sub_b"]);
  } finally { await h.stop(); }
});

test("quota recovery warns before the job deadline and reports one resumption, not a result", async () => {
  const h = harness("fallback");
  try {
    await h.start();
    await h.spawn("a");
    const now = Date.now();
    h.deadlines.set("sub_a", new Date(now + 60000).toISOString());
    h.retries.set("sub_a", { startedAtMs: now, delayMs: 300000, recoveryAttempt: 1, errorMessage: "private" });
    await h.pump();
    expect(h.sent[0].message.content).toContain("expires before retry");
    h.deadlines.set("sub_a", new Date(now + 600000).toISOString());
    await h.pump();
    expect(h.sent[1].message.content).toContain("paused for quota recovery (1/2). Next attempt");
    h.retries.delete("sub_a");
    h.recoveries.set("sub_a", 1);
    await h.pump();
    await h.pump();
    expect(h.sent).toHaveLength(3);
    expect(h.sent[2].message.content).toContain("resumed after quota pause (1/2)");
    await h.finish("sub_a");
    expect(ids(h.sent[3].message)).toEqual(["sub_a"]);
  } finally { await h.stop(); }
});

test("fallback mode holds a wave until its last member settles and sends one message in spawn order", async () => {
  const h = harness("fallback");
  try {
    await h.start();
    await h.spawn("a", "w1");
    await h.spawn("b", "w1");
    await h.spawn("c");
    await h.spawn("d", "w2");
    await h.finish("sub_c");
    expect(h.sent.map(entry => ids(entry.message))).toEqual([["sub_c"]]);
    expect(h.sent[0].message.details).toEqual({ jobId: "sub_c", name: "C", machine: "box-a", status: "done" });
    await h.finish("sub_b");
    expect(h.sent).toHaveLength(1);
    await h.finish("sub_d");
    expect(h.sent.map(entry => ids(entry.message))).toEqual([["sub_c"], ["sub_d"]]);
    h.reports.set("sub_a", "boom");
    await h.finish("sub_a", "failed");
    expect(h.sent).toHaveLength(3);
    const wave = h.sent[2];
    expect(ids(wave.message)).toEqual(["sub_a", "sub_b"]);
    expect(wave.message.details.wave).toBe("w1");
    expect(wave.options).toEqual({ deliverAs: "followUp", triggerTurn: true });
    expect(wave.message.content.indexOf("sub_a")).toBeLessThan(wave.message.content.indexOf("sub_b"));
    expect(wave.message.content).toContain("ended: failed");
    expect(wave.message.content).toContain("boom");
    expect(wave.message.content).toContain("report of sub_b");
  } finally { await h.stop(); }
});

test("fallback mode: a cancelled member releases the rest and a later spawn starts a new wave", async () => {
  const h = harness("fallback");
  try {
    await h.start();
    await h.spawn("a", "w1");
    await h.spawn("b", "w1");
    await h.finish("sub_b");
    expect(h.sent).toHaveLength(0);
    await h.cancel("sub_a");
    await h.pump();
    expect(h.sent.map(entry => ids(entry.message))).toEqual([["sub_b"]]);
    await h.spawn("c", "w1");
    await h.finish("sub_c");
    expect(h.sent.map(entry => ids(entry.message))).toEqual([["sub_b"], ["sub_c"]]);
  } finally { await h.stop(); }
});

test("fallback mode: a session restored mid-wave still groups the wave", async () => {
  const entries = [];
  const first = harness("fallback", entries);
  try {
    await first.start();
    await first.spawn("a", "w1");
    await first.spawn("b", "w1");
    await first.finish("sub_b");
    expect(first.sent).toHaveLength(0);
  } finally { await first.stop(); }
  expect(entries.filter(entry => entry.data.state === "spawned").map(entry => entry.data.wave)).toEqual(["w1", "w1"]);
  expect(entries.some(entry => entry.data.state === "settled")).toBe(false);
  const second = harness("fallback", entries);
  try {
    second.status.set("sub_a", "running");
    second.status.set("sub_b", "done");
    await second.start();
    await second.pump();
    expect(second.sent).toHaveLength(0);
    await second.finish("sub_a");
    expect(second.sent.map(entry => ids(entry.message))).toEqual([["sub_a", "sub_b"]]);
  } finally { await second.stop(); }
});

test("external mode passes the wave as deliveryGroup and still holds completions for hosts that ignore it", async () => {
  const h = harness("external");
  try {
    await h.start();
    await h.spawn("a", "w1");
    await h.spawn("b", "w1");
    await h.spawn("c");
    await h.spawn("d", "w2");
    await h.spawn("e", "w2");
    expect(h.registered.map(spec => spec.deliveryGroup)).toEqual(["w1", "w1", undefined, "w2", "w2"]);
    expect("deliveryGroup" in h.registered[2]).toBe(false);
    // This fake host ignores deliveryGroup, as omp builds without it do: the plugin's hold alone groups the wave.
    await h.finish("sub_c");
    expect(h.completions.map(entry => entry.jobId)).toEqual(["sub_c"]);
    await h.finish("sub_b");
    await h.finish("sub_e");
    expect(h.completions.map(entry => entry.jobId)).toEqual(["sub_c"]);
    await h.finish("sub_a", "failed");
    expect(h.completions.map(entry => [entry.jobId, entry.status])).toEqual([["sub_c", "done"], ["sub_a", "failed"], ["sub_b", "done"]]);
    await h.finish("sub_d", "canceled");
    expect(h.completions.map(entry => [entry.jobId, entry.status]).slice(3)).toEqual([["sub_d", "cancelled"], ["sub_e", "done"]]);
    expect(h.sent).toHaveLength(0);
  } finally { await h.stop(); }
});

test("agent mode records the job's transcript, returns its report and fails a job that did not end done", async () => {
  const h = harness("agent");
  try {
    await h.start();
    h.status.set("sub_a", "done");
    h.events.set("sub_a", [
      { type: "message_end", message: { role: "user", content: "task a", timestamp: 1 } },
      { type: "message_end", message: { role: "developer", content: "note", timestamp: 2 } },
      { type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "did a" }], provider: "p", model: "m", usage: { input: 3, output: 4 }, timestamp: 3 } },
    ]);
    await h.spawn("a");
    expect(h.replies[0]).toContain("runs as subagent agt_A");
    expect(h.registered[0]).toMatchObject({ name: "A", agent: "supervisor", recordOperatorMessages: false });
    expect(await h.runs[0].result).toEqual({ text: expect.stringContaining("report of sub_a") });
    expect(h.runs[0].appended.map(message => message.role)).toEqual(["user", "assistant"]);
    expect(h.runs[0].appended[1].usage).toEqual({ input: 3, output: 4 });
    h.status.set("sub_b", "error");
    await h.spawn("b");
    expect((await h.runs[1].result).error).toContain("report of sub_b");
  } finally { await h.stop(); }
});

for (const how of ["agent", "job"]) {
  test(`${how} mode leaves the remote job running when the session ends and cancels it on a cancel`, async () => {
    const h = harness(how);
    try {
      await h.start();
      await h.spawn("a");
      await h.spawn("b");
      h.runs[0].abort(true);
      h.runs[1].abort(false);
      expect((await h.runs[0].result).text).toContain("keeps running");
      expect((await h.runs[1].result).text).toContain("canceled");
      expect(h.cancels).toEqual(["sub_b"]);
      // sub_a stays unsettled, so the next session follows it again.
      expect(h.entries.filter(entry => entry.data.state === "settled").map(entry => entry.data.jobId)).toEqual(["sub_b"]);
    } finally { await h.stop(); }
  });

  test(`${how} mode holds a wave member's result until the last member settles`, async () => {
    const h = harness(how);
    try {
      await h.start();
      const gate = Promise.withResolvers();
      h.gates.set("sub_a", gate.promise);
      h.status.set("sub_a", "done");
      await h.spawn("a", "w1");
      await h.spawn("b", "w1");
      if (how === "job") expect(h.registered.map(entry => entry.options)).toEqual([{ intent: "Remote job A on box-a" }, { intent: "Remote job B on box-a" }]);
      let released = false;
      h.runs[0].result.then(() => { released = true; });
      gate.resolve();
      await h.pump();
      expect(released).toBe(false);
      h.runs[1].abort(false);
      expect((await h.runs[0].result).text).toContain("report of sub_a");
      expect((await h.runs[1].result).text).toContain("canceled");
    } finally { await h.stop(); }
  });
}

test("agent mode continues an ended job on a follow-up and tracks each continuation in the same agent", async () => {
  const h = harness("agent");
  try {
    await h.start();
    h.status.set("sub_a", "done");
    await h.spawn("a");
    expect((await h.runs[0].result).text).toContain("report of sub_a");
    const spec = h.registered[0];
    // The Supervisor resumes the ended job as sub_a2; the follow-up turn tracks and records it.
    h.continuations.set("sub_a", "sub_a2");
    h.status.set("sub_a2", "done");
    h.events.set("sub_a2", [{ type: "message_end", message: { role: "user", content: "more", timestamp: 4 } }]);
    h.startRun(turn => spec.onFollowUp({ from: "user", text: "more", operator: true }, turn));
    expect((await h.runs[1].result).text).toContain("report of sub_a2");
    expect(h.runs[1].appended.map(message => message.content)).toEqual([[{ type: "text", text: "more" }]]);
    expect(h.entries.filter(entry => entry.data.jobId === "sub_a2").map(entry => entry.data.state)).toEqual(["spawned", "settled"]);
    // The next follow-up continues the chain's tail, and mid-turn messages reach the running continuation.
    h.continuations.set("sub_a2", "sub_a3");
    h.status.set("sub_a3", "running");
    h.startRun(turn => spec.onFollowUp({ from: "Main", text: "again" }, turn));
    await h.pump();
    await spec.onMessage({ from: "Main", text: "hi" });
    h.runs[2].abort(false);
    expect((await h.runs[2].result).text).toContain("canceled");
    expect(h.steers.map(({ name, job_id, text, mode }) => [name, job_id, text, mode])).toEqual([
      ["message", "sub_a", "more", "follow_up"],
      ["message", "sub_a2", "Main: again", "follow_up"],
      ["steer", "sub_a3", "Main: hi", "steer"],
    ]);
    expect(h.cancels).toEqual(["sub_a3"]);
  } finally { await h.stop(); }
});
