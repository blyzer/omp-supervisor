# omp-supervisor

`omp-supervisor` is a durable job control plane for [omp](https://github.com/can1357/oh-my-pi) sessions. It spawns jobs on your local host, on remote machines over SSH, on vendor cloud agents, and on self-hosted agent servers. You can steer running jobs, continue finished jobs in the same session, run recurring cron prompts, and send messages between live `omp` sessions. Jobs keep running after the session that started them exits.

Three concepts stay separate across every tool:

- **Launch machines (`machines`):** Configured targets where a new job can run, identified by an exact machine ID such as `mac` or `devin`.
- **Supervisor jobs (`sub_...`):** Durable runs started with `remote` op `spawn` (MCP tool `run`) or `cron`. You can inspect, steer, extend, cancel, and read results from them.
- **Registered agents (`agt_...`):** Independently opened `omp` sessions enrolled in the live agent registry (`remote` op `list`, MCP tool `agents`). You can inspect them and send prompts to them, not launch or cancel them.

## Contents

- [Install](#install)
- [Quick start](#quick-start)
- [Working with jobs](#working-with-jobs)
- [Machines](#machines)
- [Access policy](#access-policy)
- [Model policy](#model-policy)
- [Job tools, cost limits, and backend options](#job-tools-cost-limits-and-backend-options)
- [Cron and schedules](#cron-and-schedules)
- [Registry, multi-host hubs, and auth](#registry-multi-host-hubs-and-auth)
- [Configuration reference](#configuration-reference)
- [Troubleshooting](#troubleshooting)
- [Build from source and license](#build-from-source-and-license)

## Install

### Using the fork hub

For retryable launches, use this branch's Go hub. From a checkout with Go 1.23+ and Node.js installed, run the following before opening OMP.

```sh
cd plugins/supervisor
npm run build:hub
```

This installs a platform-specific binary under `~/.omp/supervisor/bin/`. A running service is left alone. Check `/supervisor status` for the connected distribution and confirmed retry support. Restart your existing hub separately when ready to switch binaries.

Local bootstrap selects an absolute `SUPERVISOR_BINARY` path first. Otherwise it uses the locally built fork unless you explicitly select a GitHub release repository with `SUPERVISOR_RELEASE_REPO=owner/repo`. Without either, ordinary jobs can use the upstream Xytronix v0.10.0 release. The downloaded binary cache includes repository, version and platform. A custom release must provide matching v0.10.0 assets and SHA256SUMS.

The client checks the caller's `capabilities` response before every keyed spawn or schedule. An unavailable, denied or incompatible response stops the launch. Ordinary unkeyed calls still work on older hubs. Hub discovery includes implementation identity, per-operation permissions and readiness, plus per-action cron permissions. Target availability and resource limits still depend on the selected machine.

### Choosing tools

Set global OMP settings or override them at startup with `SUPERVISOR_FEATURE_REMOTE`, `SUPERVISOR_FEATURE_CRON` and `SUPERVISOR_FEATURE_TRACKING`.

```json
{"supervisor":{"features":{"remote":"auto","cron":"supervisor","tracking":"disabled"}}}
```

- `auto` keeps existing names and fills gaps. Status reports inactive tools and incompatible schemas. A name alone never establishes native ownership.
- `native` requires a built-in tool. The plugin reports a missing or incompatible provider without registering a substitute.
- `supervisor` requests the plugin tool. If the name is occupied, the plugin uses `supervisor_remote` or `supervisor_cron` unless that alias is occupied too.
- `disabled` suppresses that plugin tool. Existing host tools and the explicit `/supervisor cron` command remain available.
- Tracking accepts `auto` (only for plugin-owned jobs) or `disabled` (read results by job ID). Restart OMP after changing these settings.

### Startup and shared services

Client settings apply to one installation. To defer local startup until an explicit Supervisor operation, set `SUPERVISOR_BOOTSTRAP=on-demand`. The default local endpoint then operates in tool-only mode. It skips interactive enrollment and inbox polling. Concurrent calls share one startup attempt. Status and discovery probes never start a process. Keep the default for interactive agent registration. An explicitly configured remote hub stays external.

Fabric's direct provider connects to an existing hub over MCP. A local Fabric session or resident agent can run without this plugin. Startup through the plugin is triggered by its own tools, not by an independent MCP client.

Set `SUPERVISOR_DISABLED_SERVICES` **on the Go hub** before startup to skip optional services across all clients. For example, `SUPERVISOR_DISABLED_SERVICES=cron,schedule,grok_asks,retention` keeps durable keyed launches and completion delivery. Unset means all services are enabled. Unknown names fail startup. Restart the hub to apply changes.

| Name | Effect while disabled |
| --- | --- |
| `cron` | Skip cron storage, ticker and tool registration |
| `schedule` | Skip the follow-up store, recovery and tool. Cron still receives job completion events |
| `grok_asks` | Skip the pending Grok ask store |
| `retention` | Skip the startup and periodic capture retention worker |
| `idempotency` | Skip the deduplication store and reject keyed launches |
| `callbacks` | Skip the completion outbox worker and refuse new completion requests |

Discovery reports the flags under `services`. Check operation readiness and caller permissions separately. Jobs and the agent registry remain core services. These switches do not shrink the binary. Existing state files remain on disk. Drain pending work before disabling services, including schedules that need callbacks. Re-enabling can reconcile overdue work according to the saved schedule or cron policy.

### Plugin install

Install the plugin inside `omp`:

```sh
omp plugin marketplace add blyzer/omp-supervisor
omp plugin install omp-supervisor@omp-supervisor
```

When using release bootstrap, the first interactive session downloads the `supervisor` binary for your platform (`linux`, `darwin`, or `windows` on `amd64` or `arm64`), verifies its checksum against the release `SHA256SUMS`, starts the service on `127.0.0.1:18200`, and writes `~/.omp/agent/supervisor-connection.json`. Later sessions reuse the running service and restart it if it stops.

- Set `SUPERVISOR_BOOTSTRAP=0` to disable automatic binary download and local startup.
- Headless sessions (print mode, RPC mode, and subagents) skip bootstrap and agent registration unless `SUPERVISOR_AGENT_FORCE=1` is set.
- If a standalone extension already exists at `~/.omp/agent/extensions/supervisor-agent.js`, the plugin stays inactive and displays a warning so the session is not registered twice. Delete that file or uninstall the plugin to keep one copy.
- The plugin does not mount the Supervisor MCP server into sessions: the `remote` and `cron` tools cover its operations over HTTP. To call the raw MCP tools anyway, add `<SUPERVISOR_URL>/mcp` to your own `omp` MCP configuration.

### Server binary

Prebuilt binaries for Linux, macOS, and Windows are published on the [GitHub releases](https://github.com/Xytronix/omp-supervisor/releases) page. You can also build the binary directly from `plugins/supervisor/src` (see [Build from source and license](#build-from-source-and-license)).

When you start the binary yourself without the plugin wrapper, it listens on `127.0.0.1:8000` by default (`FASTMCP_HOST` and `FASTMCP_PORT`). When the plugin starts the binary, it sets `FASTMCP_PORT` from `SUPERVISOR_PORT` (default `18200`).

### Connection file

Clients read `~/.omp/agent/supervisor-connection.json` at every session start. Keep this file private (`0600` on Unix, owner-only on Windows) and never commit it.

```json
{
	"url": "http://127.0.0.1:18200",
	"token": "<hub registry token>",
	"machine": "workstation",
	"caller_token": "<optional caller token for policy.json>"
}
```

Precedence for each setting:

- **Hub URL:** `SUPERVISOR_URL` overrides `url` in `supervisor-connection.json`, which overrides the local plugin hub address.
- **Registry token:** `SUPERVISOR_TOKEN` overrides `token` in `supervisor-connection.json`, which overrides the local hub's `registry-token` file (local hub mode only).
- **Caller token:** `SUPERVISOR_CALLER_TOKEN` overrides `caller_token` in `supervisor-connection.json`.
- **MCP endpoint:** `SUPERVISOR_MCP_URL` overrides the `omp` setting `supervisor.mcpUrl`, which overrides `<url>/mcp`. The extension sends the registry bearer token only when the MCP endpoint shares the hub URL's origin.

### Windows

Hubs, clients, and SSH spawn targets all run on Windows. Bootstrap downloads `supervisor-windows-amd64.exe` or `supervisor-windows-arm64.exe` and starts it without a console window. For a Windows spawn target, enable the OpenSSH server, install Node.js 18 or newer, and install `omp` at `%LOCALAPPDATA%\omp\omp.exe` (or set `OMP_BIN`).

## Quick start

Start an interactive `omp` session after installing the plugin.

1. Verify that the local hub is running:

```text
/supervisor status
```

You should see mode `hub-local` (or `client` on a remote client), `health: healthy`, `remote tool: registered by this plugin` (or `native remote tool` if your `omp` build ships its own), and an `agt_...` agent ID.

2. Inspect the configured launch machines:

Ask `omp` to run `remote` with `op: "machines"`. On a fresh install, this lists your local host as the default launch target.

3. Spawn your first durable job:

Ask `omp` to run `remote` with `op: "spawn"`, for example:

```json
{
	"op": "spawn",
	"message": "Inspect this repository and summarize the test layout.",
	"cwd": "/path/to/repo",
	"maxTime": "30m"
}
```

The tool returns a receipt with a `sub_...` job ID. Do not poll `status` or `result`: the plugin delivers the final result automatically once the job settles.

4. Follow or inspect the run:

- Run `/supervisor jobs` to list jobs started by this session.
- Run `/supervisor transcript <job id or name>` to open a full-screen live transcript viewer (`q` or `Esc` closes it, arrows and `PgUp`/`PgDn` scroll, `End` follows live).
- Ask `omp` for `remote` with `op: "result"` and `to: "<sub_id>"` to fetch a completed job's report later (for example after a print-mode session exits).

## Working with jobs

### The `remote` tool

The plugin registers a `remote` tool with 18 operations mapped to the Supervisor MCP server:

| Category | Operations | Notes |
| --- | --- | --- |
| Discovery | `machines`, `models`, `jobs` | `machines` lists launch targets or backend inventories. `models` queries roles, fallback chains, and model IDs on a host. `jobs` pages retained jobs newest first. |
| Job lifecycle | `spawn`, `status`, `result`, `events`, `cancel`, `extend`, `link` | Job ops take an exact `sub_` ID in `to`. `cancel` also accepts `scheduleId` to drop a pending follow-up. |
| Mid-run and follow-up | `steer`, `message`, `schedule` | `steer` and `message` send input into a running job or continue a finished one. `schedule` queues a new job to run after `to` finishes. |
| Live sessions | `list`, `agent`, `prompt` | `list` lists registered `agt_` sessions and running steerable jobs. `agent` inspects one session. `prompt` sends a message to an `agt_` agent. |
| Saved transcripts | `sessions`, `session` | `sessions` searches saved local `omp` sessions. `session` reads one conversation by `sessionId`. |

At session start the plugin checks the OMP tool catalog for `cron`. If another tool owns that name, the plugin keeps it and leaves `/supervisor cron` available for hub schedules. Check `/supervisor status` for ownership. Older hosts without a catalog keep automatic registration.

If your `omp` build already provides a native `remote` tool, the plugin leaves it in place and disables its own job tracker so jobs are not tracked twice. In that case, `/supervisor jobs` reads this session's jobs directly from the hub.

### Retrying a launch and receiving completion

Give `remote` `spawn` or `schedule` an `idempotencyKey` when you need to retry after losing a response. Reuse the key with the same arguments to retrieve the original job or schedule. Changing the request under the same key is an error. Keys are scoped to the caller and operation. Anonymous callers share a scope, so use a project-specific prefix. If the hub cannot confirm what happened before a crash, inspect `jobs` rather than launching a duplicate.

To request a notification, set `notifyOnCompletion: true` and `parentAgentId` to a configured webhook ID or an exact registered agent or session ID. Agent delivery requires permission to prompt the recipient. The hub persists pending notifications and retries failed deliveries across restarts. Webhook consumers should deduplicate on `event_id`, since delivery is at least once.

Direct MCP clients can check `capabilities` before asking `run` or `schedule` for `idempotency_key`, `notify_on_completion` and `completion_target`. The target is separate from the job's `parent_agent_id` linkage. The plugin refuses an unsupported keyed launch rather than silently dropping the key.

Based on [Blyzer's keyed launches and completion callbacks](https://github.com/blyzer/omp-supervisor/pull/1).

### Live tracking and transcripts

Spawned jobs are tracked by the session that started them. The plugin selects the first available integration:

- **`ctx.agents` (external-agent API of forked `omp` builds):** Each job appears as a subagent in the roster and HUD. Its transcript opens in the transcript viewer, `wait` blocks on it, cancelling it cancels the remote job, and messages to `agent://<id>` steer or follow up on the job.
- **`ctx.startAgent` (`omp` 19.4.9 and later):** Each job appears as a subagent in the roster, Agent Hub, and HUD, with its result readable through `agent://<id>`, its transcript through `history://<id>`, and its tokens and cost counted from its messages. `wait` blocks on it, cancelling it cancels the remote job, and messages to `agent://<id>` while it runs steer the job. A message after the job ended continues its session as a new job that the same subagent tracks, adding to the same transcript. When the session ends, the job keeps running on the hub.
- **`ctx.asyncJobs` (forked builds) or `ctx.startAsyncJob` (`omp` 19.4.9 and later):** Each job appears in `wait` and the job list with a live progress line showing the current tool or last assistant line and observed model. Cancelling it cancels the remote job; ending the session leaves it running.
- **Any other `omp` build:** The plugin polls running jobs, displays progress in a widget, and delivers each result as a follow-up message that starts a new turn. Print-mode sessions may exit before a job finishes; fetch the output later with `remote` op `result`.

The session stores only job IDs, wave names, and event cursors, so resuming a session restores job and wave tracking, including jobs that kept running while `omp` was closed.

### Steering, continuing, and deadlines

- **Mid-run steering:** `steer` (alias `message`) delivers input to a running RPC job. Set `mode` to `steer` (default, interrupts the current turn), `aside` (lands at a step boundary without aborting the active tool batch), or `follow_up` (runs when the agent would otherwise finish). Print-mode jobs and jobs whose hub restarted cannot be steered mid-run.
- **Continuing finished jobs:** Sending `steer` or `message` to a finished `omp` job (`done`, `error`, or `canceled`) launches a new job that resumes the original session (`-r`), inheriting machine, `cwd`, model selector, effort, tool limits, and `maxTime`. Sending to an older link in a continuation chain walks forward to the newest link.
- **Deadlines and `extend`:** Remote `omp` jobs and agent backend jobs default to `maxTime: "6h"` (local `omp` jobs without `max_time` have no limit). Valid durations run from `1s` to `24h`. Use `extend` with `to` and either `maxTime` (new total limit from start, such as `8h`) or `add` (added to the current deadline, such as `2h`). When a deadline expires, the Supervisor aborts the job with status `error`, exit code `124`, and `termination_reason` set to `timed_out`.

### Discovering hub features

Call the MCP tool `capabilities` with `{}` before requesting a retryable launch.
Allowlisted callers need the `capabilities` operation in their policy.
For `protocolVersion: 1`, check `operations.run` or `operations.schedule`.
Require `allowed`, `ready` and `idempotency_key` to all be true for that operation.
If discovery is denied, missing or an unknown version, treat safe retries as unconfirmed.
Use `machines` separately for target features. Launches still enforce machine and model policy.

`completion.notify_on_completion` indicates support for completion requests.
`completion.callback_webhooks_configured` means the hub parsed at least one
`SUPERVISOR_CALLBACK_WEBHOOKS` entry. The launch validates the specific target.
Discovery never contacts a receiver or lists target IDs, endpoints or credentials.

### Upgrading from the 0.7.2 fork

Keep the same data directory and caller identity. Stop the older hub before
starting this one. Drain outstanding callbacks before upgrading because 0.10
adds a generation to the delivery ID. Previously reserved format 2 keys keep
their original argument comparison, including `parent_agent_id`. Replay them
with the original request. New launches use upstream 0.10 semantics.
Use the locally built fork for service switches and opt-in peer questions.

### Idempotent launches and completion callbacks

These two `run` options are for programs that launch jobs on their own schedule and must survive their own restarts, such as workflow engines.

- **`idempotency_key` on `run` and `schedule`:** Pass a key of up to 256 bytes that is unique per launch or follow-up. Repeating the call with the same key and the same arguments returns what the first call created (`idempotent_replay: true`) instead of creating another. The same key with different arguments is refused.
  - **What a replay returns:** `run` returns the job. `schedule` returns the schedule with its current `status` and, once it fired, `child_job_id`.
  - **Compared arguments for `run`:** machine, prompt, model, thinking, cwd, session, tools, limits, options and the notification fields.
  - **Compared arguments for `schedule`:** target `job_id`, prompt, model, thinking, cwd, limits, `resume`, `steerable` and the notification fields.
  - Linkage (`parent_*`, `root_session_id`, `secondary_parents`) and `source` are never compared, so a client that restarted can retry with new linkage.
  - **Scope and storage:** keys are scoped to the caller token from `policy.json` and to the tool, so `run` and `schedule` keys never collide. All anonymous callers share one scope, so prefix keys with your own identity. Reservations are fsynced under `<SUPERVISOR_DATA_DIR>/idempotency` before the call takes effect and survive restarts. `jobs` shows each job's key.
  - **Interrupted calls:** if the hub stops mid-call and the job or schedule was never recorded, the key turns `indeterminate` and the call fails rather than risk a duplicate. Inspect `jobs`, then use a new key. A call that failed with an error releases its key.
  - A concurrent call waits up to 30 seconds for the first launch. If it is still in progress, retry later with the same key.
  - The `remote` tool passes the key as `idempotencyKey` on `spawn` and `schedule`.
- **`notify_on_completion` with `completion_target` (defaults to `parent_agent_id`):** sends one callback when the job reaches `done`, `error`, or `canceled`. The target is one of:
  - a `grok-*` peer from `SUPERVISOR_COMPLETION_WEBHOOKS`
  - any other webhook id from `SUPERVISOR_CALLBACK_WEBHOOKS` (same `id`/`name`/`url`/`key` objects; ids are lowercase letters and digits joined by hyphens and must not start with `grok-`)
  - the exact `agt_` id or session id of a live registered agent. The callback is an `aside` prompt, or a `follow_up` for older bridges. The launching caller needs the `prompt` op. Names and id prefixes never match.
- **Callback delivery:** webhooks receive the `job.terminal` JSON payload with `Authorization: Bearer <key>`, an `event_id` (`<job_id>:completion:<generation>`), and `delivery_attempt`.
  - The callback state lives in the job record. Failed deliveries retry with the cron outbox backoff (`30s`, `2m`, `10m`, `30m`, `1h`; 6 attempts) and continue after a hub restart. `status` and `jobs` show the job, and the job file holds `completion_notify`.
  - Delivery is at least once, so deduplicate on the full `event_id`.
  - Jobs that were running when the hub stopped are notified once they are reconciled. Jobs that had already finished before this version are not re-notified.

### Waves and linked parents

- **Waves:** Pass the same `wave` name on back-to-back `spawn` calls to group them. Results stay held until the last member of the wave settles, then arrive together in spawn order: as one follow-up, or, when jobs run as `ctx.startAgent` subagents or `ctx.startAsyncJob` jobs, as back-to-back job results (`wait` on a member blocks until the wave is released). Failed members deliver their errors with the rest; a cancelled member releases the wave. Spawning again with the same name after release starts a new wave.
- **Linked parents:** Pass `parents` (an array of root session IDs) on `spawn`, or call `link` later with the owning parent identity, so other root sessions also observe the job and receive its result. Job-scoped calls carry the caller's session ID as proof: `steer`, `message`, `cancel`, and `extend` from a session outside the job's owning and linked parents are refused.

### Captures and events

The `events` tool reads a job's RPC stream with resumable byte cursors (`after`, `limit`).

- **Coalescing:** `SUPERVISOR_CAPTURE_COALESCE_MS` (default `1000`, range `0..60000`) keeps at most one `tool_execution_update` and one `tool_stream_update` snapshot per tool call per window, flushing held snapshots before boundaries and EOF. Set `0` for a byte-exact log.
- **Compression:** Once a job ends and its capture drains, `<job_id>.log` is replaced with an indexed multi-member gzip file `<job_id>.log.gz` (`SUPERVISOR_CAPTURE_COMPRESS=0` disables this). Byte cursors stay valid across compression because member headers store uncompressed offsets.
- **Off-host archive:** Set `SUPERVISOR_CAPTURE_ARCHIVE_TARGET` (`user@host:/abs/path`) to archive acknowledged captures over SSH after verification and remove local copies. Set `SUPERVISOR_CAPTURE_ARCHIVE_RETENTION_DAYS` (default `30`, range `1..365`) for expiry, and `SUPERVISOR_CAPTURE_FORBIDDEN` to block an archive path subtree.

## Machines

### `omp` hosts over SSH

The hub runs jobs on remote machines over SSH using `omp-rpc-host.mjs`. Add targets on the hub host:

```text
/supervisor target add mac my-mac
/supervisor target add win my-windows-box --os windows
/supervisor target list
/supervisor target remove mac
```

`target add` runs these steps:

1. Checks key-based `ssh` with `BatchMode=yes`.
2. Locates `node` (Node.js 18 or newer, including Windows).
3. Copies `omp-rpc-host.mjs` into `~/.omp/agent/` (`%USERPROFILE%\.omp\agent\` on Windows; override the relative path with `--dir`).
4. Writes or updates the entry in `~/.omp/supervisor/machines.json` (or `SUPERVISOR_REMOTE_MACHINES_FILE`).
5. Calls the Supervisor `machines` tool to confirm the new target appears.

The remote host needs `omp` installed at `~/.local/bin/omp`, `%LOCALAPPDATA%\omp\omp.exe`, on `PATH`, or at `OMP_BIN`. Launch arguments (`cwd`, `model`, `session_id`, prompt) travel as JSON over SSH stdin, never as shell strings.

Set `"default": true` on at most one entry in `machines.json` to make it the target when `spawn` omits `machine`. With no default entry, omitted `machine` runs on the hub host.

For relay or jump setups, pass `--proxy-command <command...>` (must come last on the command line) and zero or more `--ssh-option Key=Value` flags. Allowed SSH option keys are `User`, `Port`, `IdentityFile`, `IdentitiesOnly`, `HostKeyAlias`, `UserKnownHostsFile`, `StrictHostKeyChecking`, `HostName`, and `ConnectTimeout`.

### Factory computers as SSH targets

A persistent Factory Droid Computer can run `omp` as a regular SSH spawn target. The Supervisor binary includes a built-in relay client (`factory-tunnel`), so no `droid` CLI is needed at job time. Set `FACTORY_API_KEY` (or `FACTORY_API_KEY_FILE`) for both the Supervisor service and the session running `target add`.

1. Create the computer (it pauses when idle and resumes on SSH connect):

```sh
supervisor-<os>-<arch> factory-computer create omp-factory [--environment <id|name>]
```

The `factory-computer` subcommand also supports `list`, `get`, `resume`, `reboot`, and `delete`.

2. Authorize an SSH key once using the Factory CLI relay channel:

```sh
droid computer ssh omp-factory -- true
```

This installs `~/.factory/.ssh/id_ed25519` on the computer; you can also append your own public key to `~/.ssh/authorized_keys` during that session.

3. Register the computer on the hub:

```text
/supervisor target add omp-factory factory-user@omp-factory \
  --factory-computer omp-factory \
  --ssh-option IdentityFile=~/.factory/.ssh/id_ed25519 \
  --ssh-option HostKeyAlias=factory-omp-factory
```

The `--factory-computer` flag saves `factoryComputer` in `machines.json`, `--ssh-option` saves the SSH options, and SSH connects through `ProxyCommand=<supervisor binary> factory-tunnel omp-factory`. Install `omp` on the computer (Node.js is included on the default image), then spawn with `machine: "omp-factory"`.

### Cloud agent backends

Cloud backends need no vendor CLI on your machine or on the hub host at job time. Every cloud backend talks HTTPS directly from the hub host using credentials in its environment or key files, or, for `devin`, `factory`, and `kimi-agents`, the matching omp login (see [Credentials from omp logins](#credentials-from-omp-logins)).

Cloud backend jobs follow the same job contract: `remote` op `spawn` returns a `sub_` ID, and `status`, `events`, `result`, `steer`/`message`, `cancel`, `maxTime`, and completion delivery all work. The Supervisor polls the vendor API and writes transcript entries into the job's `events` log.

Each backend advertises its capabilities in `machines` under `capabilities.backend` (`steer`, `resume`, `cancel`, `events`):

- If a backend lacks `steer` or `resume`, the Supervisor refuses `steer` or `spawn` with `sessionId` before calling the vendor.
- If a backend lacks `cancel`, `cancel` and deadlines stop local tracking only. The job status sets `vendor_cancel` to explain that the remote job continues running, and `released` is `false`.
- Call `remote` op `machines` with `machine` set to a backend to inspect its models and inventory names; pass `inventory` to list one inventory.

Setting a vendor's API key in the Supervisor environment makes that backend appear in `machines` under its kind name with no `machines.json` entry; an omp API key login that the vendor accepts does the same. Add an entry in `machines.json` to rename a machine, configure multiple accounts or organizations, set defaults, attach a `policy` block, or run a backend on an omp subscription login. Never put raw secrets in `machines.json`; use `api_key_env` or `api_key_file` instead.

#### Credentials from omp logins

If you run `omp` with the omp auth broker, the Supervisor can use your omp logins instead of separate vendor keys. When a backend has no explicit key (environment variable, key file, or the variable named by `api_key_env`), it reads the matching omp login from the broker. An explicit key always wins, and the broker is then never read. Each mapping was checked against the vendor's agent API with a read-only call:

| Kind | omp provider | Credential | Listed in `machines` without an entry | Sent as |
| --- | --- | --- | --- | --- |
| `devin` | `devin` (also logins made with `devin-cli`, `devin-manual`, `devin-windsurf`) | OAuth login | No | `Bearer devin-session-token$<token>`; the organization comes from `GET /v3/self` per login |
| `factory` | `factory-droid` | OAuth login | No | `Bearer <token>` plus `X-Factory-Org-Id` from the login (unless `FACTORY_ORG_ID` is set) |
| `kimi-agents` | `moonshot` | API key | Yes, like `KIMI_API_KEY` | `Bearer <key>` |

- **Quota rule:** a subscription OAuth login spends plan quota, so it serves only a machine that has a `machines.json` entry (for example `{"devin": {"kind": "devin"}}`). A plain API key also enables the machine under its kind name while the broker holds one, the same way an environment key does. The broker answer for `machines` is cached for 30 seconds.
- **Choosing a login:** `credential_id` or `account` (email, identity key, or account ID) in machine `options` pins one login; the same keys in spawn `options` pin it per job. Without either, the first login without an active block is used. The job records only the credential ID (`credential_id` in `status`), and every later poll, steer, result, and cancel uses that login. The `accounts` inventory lists the logins (IDs, email, account ID, blocked flag; never tokens).
- **Finding the broker:** `auth_broker_url` in machine `options`, else `SUPERVISOR_AUTH_BROKER_URL`, else `OMP_AUTH_BROKER_URL`, else `auth.broker.url` in omp's `~/.omp/agent/config.yml`, else `http://127.0.0.1:8765` (where `omp auth-broker serve` listens by default) when a broker bearer token is available. The bearer comes from `SUPERVISOR_AUTH_BROKER_TOKEN`, `OMP_AUTH_BROKER_TOKEN`, `auth_broker_token_file` / `SUPERVISOR_AUTH_BROKER_TOKEN_FILE`, `auth.broker.token` in omp's `config.yml`, or `~/.omp/auth-broker.token` (created by `omp auth-broker token`). A hub on the same host as `omp auth-broker serve` therefore needs no extra configuration.
- **Still need their own key:** `cursor` and `grok-cloud` accept only dashboard API keys (the omp `cursor` and `xai-grok-build` logins get `Invalid User API Key`); `copilot` needs repository write access, while the omp `github-copilot` login is granted `read:user` only; `jules` needs a Jules API key (the omp Google logins are refused because the Jules API is not enabled in their projects); `kimi-agents` refuses the omp `kimi-code` login; `openhands`, `ona`, `warp`, `amp`, and `codegen` have no omp provider.

#### Devin (`devin`)

Uses the Devin v3 API (`https://api.devin.ai`).

- **Environment variables:** `DEVIN_API_KEY` (service user key `cog_...` or personal API key, preferred), optional `DEVIN_ORG_ID` (looked up via `GET /v3/self` when unset), `DEVIN_DEFAULT_MODE` (`lite`, `normal`, `fast`, `fusion`, `ultra`, `fast-ultra`, `swe-2-medium`, `swe-2-high`, `swe-2-max`), `DEVIN_MAX_ACU_LIMIT`, `DEVIN_POLL_INTERVAL` (default `15s`), `DEVIN_API_URL`. Optional CLI-derived login alternative: `DEVIN_SESSION_TOKEN` or `DEVIN_SESSION_TOKEN_FILE` (re-read on every request; sent as `devin-session-token$<token>`, prefer `DEVIN_API_KEY`).
- **Machine options (`machines.json`):** `api_key_env`, `session_token_env`, `session_token_file`, `api_url`, `org_id`, `default_mode`, `max_acu_limit`, `poll_interval`, `credential_id`, `account`. Without a key or session token, an entry runs on your omp `devin` login.

```json
{
	"devin-team": {
		"kind": "devin",
		"description": "Devin, team org",
		"options": {
			"api_key_env": "DEVIN_TEAM_KEY",
			"default_mode": "lite",
			"max_acu_limit": 5
		}
	}
}
```

- **Spawn arguments and options:** `model` picks the Devin mode. `sessionId` messages an existing Devin session. `options` accepts `repos`, `playbook_id`, `child_playbook_id`, `knowledge_ids`, `secret_ids`, `secret_env` (names of hub environment variables sent once as session secrets), `attachment_urls`, `session_links`, `tags`, `max_acu_limit`, `platform`, `resumable`, `memory_enabled`, `structured_output_schema`, `credential_id`, and `account` (omp login for this job).
- **Lifecycle and output:** `new`, `claimed`, `resuming`, and `running` map to `running`; finished, waiting for user, or `suspended` for inactivity map to `done`; `suspended` for quota or credit reasons maps to `error`. Steering a `done` job reopens the session. `cancel` and deadlines terminate and archive the session. Requests honor `Retry-After` on 429, and session creation is never retried after a server error. `status` and `result` include `status_detail`, `url`, `pull_requests`, and `usage` (`unit: "acu"`); `result` adds attachments and structured output.
- **Inventories:** `sessions`, `session` (via `session` op with `sessionId`), `playbooks`, `knowledge`, `secrets` (metadata only), `snapshots`, `blueprints`, `platform`, plus `accounts` on an omp login.

#### Cursor and Grok Build Cloud Agents (`cursor`, `grok-cloud`)

One backend serves both: Grok Build Cloud Agents uses the Cursor Cloud Agents v1 API (`https://api.cursor.com`) with a Grok dashboard API key.

- **Environment variables:** `CURSOR_API_KEY` or `GROK_CLOUD_API_KEY` (plus `_FILE` variants re-read on every request), optional `CURSOR_API_URL` / `GROK_CLOUD_API_URL`, `CURSOR_POLL_INTERVAL` / `GROK_CLOUD_POLL_INTERVAL` (default `10s`).
- **Machine options:** `api_key_env`, `api_key_file`, `base_url`, `default_model`, `env_type` (`cloud`, `pool`, `machine`), `env_name`, `poll_interval`.
- **Spawn arguments and options:** `model` takes a model ID from the `models` inventory. `agentId` is derived from the job ID so a retried create cannot start a duplicate agent. `options` accepts `repos` (`url`, `url@ref`, or `{url, startingRef, prUrl}`), `repo`, `ref`, `branch`, `auto_create_pr`, `work_on_current_branch`, `skip_reviewer_request`, `mode` (`agent`, `plan`), `env_type`, `env_name`, `secret_env` (hub variable names sent as `envVars`), `mcp_servers`, and `model_params`.
- **Lifecycle and output:** `steer` sends `delivery: steer` into a running turn or starts a follow-up run after a run finishes. `cancel` stops the active run while leaving the agent and branch intact. `CREATING`, `RUNNING`, and `WAITING_FOR_BACKGROUND_WORK` map to `running`; `FINISHED` maps to `done`; `ERROR` and `EXPIRED` map to `error`; `CANCELLED` maps to `canceled`. `usage` reports the agent's token total.
- **Inventories:** `sessions` (agents), `session`, `runs`, `models`, `repositories`, `environments`, `usage`, `artifacts`, `me`.

#### Factory (`factory`)

Runs a job as a headless Droid turn through the Execute API (`https://api.factory.ai`) and polls the Sessions API.

- **Environment variables:** `FACTORY_API_KEY` or `FACTORY_API_KEY_FILE` (re-read on every request), optional `FACTORY_ORG_ID` (for login tokens; API keys ignore it), `FACTORY_API_URL`, `FACTORY_POLL_INTERVAL` (default `5s`), `FACTORY_APPROVAL_POLICY`.
- **Machine options:** `api_key_env`, `environment`, `computer`, `session`, `keep`, `approval_policy`, `autonomy`, `reasoning_effort`, `poll_interval`, `credential_id`, `account`. Without a key, an entry runs on your omp `factory-droid` login in the organization that login was made for.

```json
{
	"factory": {
		"kind": "factory",
		"description": "Factory Droid",
		"options": {
			"environment": "droid-environment",
			"approval_policy": "read-only"
		}
	}
}
```

- **Spawn arguments and options:** Target resolution checks `session` (same as `sessionId`), then `computer` (by ID or name), then `environment` (fresh computer from that Environment, or the org default). `model` takes a Factory model ID or `model:effort`; `reasoning_effort` sets effort explicitly on new sessions. `autonomy` (`off`, `low`, `medium`, `high`) applies after start. Fresh computers are deleted on completion or cancellation unless `keep: true` is set; existing computers and sessions are never deleted. `cancel` interrupts the running turn. `credential_id` or `account` pick the omp login for this job.
- **Approval policies (`approval_policy`):**
  - `read-only` (default): approves `low`-impact exec, MCP, script, and sandbox read calls once; denies writes, patches, edits, missions, and higher-impact commands; cancels AskUser prompts.
  - `escalate`: approves read-only calls and leaves others pending in `pending_approvals` on `status` (with `status_detail` set to `waiting_approval`). Answer them with `steer` using `approve` or `deny` (optionally followed by a request ID). Any other `steer` text sends a follow-up turn.
  - `deny`: denies every prompt.
  - `approve`: approves every prompt once (never persistent "always" choices).
- **Output and inventories:** `status` and `result` carry `factory_session_id`, `factory_computer_id`, `session_url`, whether a fresh computer was kept or deleted, and `factoryCredits` usage when reported. If the elicitation API is disabled for your organization, the job notes it once and prompts must be answered in the Factory app. Inventories: `sessions`, `computers`, `environments`, plus `accounts` on an omp login.

#### Other cloud agents

Each backend below uses one API key (and `_FILE` variant re-read on every request) against its vendor REST API. Every backend also accepts `<PREFIX>_API_URL` and `<PREFIX>_POLL_INTERVAL` (use `COPILOT_AGENT_` for Copilot) and `machines.json` options `api_key_env`, `api_key_file`, `base_url`, and `poll_interval`. Keys never appear in job state, status, or logs.

| Kind | API and base URL | Required env vars | Spawn `options` | Steer | Cancel | Default poll | Inventories |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `jules` | Google Jules v1alpha (`jules.googleapis.com`, `X-Goog-Api-Key`) | `JULES_API_KEY` | `POST /sessions`: `source` (`sources/...`) or `repo`/`repos`, `branch`, `auto_create_pr`, `require_plan_approval` | `:sendMessage`; `approve` approves a pending plan | Deletes session | `15s` | `sessions`, `sources`, `activities` |
| `copilot` | GitHub Copilot agent tasks (`api.github.com`) | `COPILOT_AGENT_TOKEN` | `repo` (required), `repos`, `base_ref`, `head_ref`, `create_pull_request` (default `true`), `custom_agent`; `model` supported | `@copilot` PR comment | Untrack only | `20s` | `sessions` |
| `openhands` | OpenHands Cloud V1 (`app.all-hands.dev/api/v1`) | `OPENHANDS_API_KEY` | `app-conversations` with `repo`, `repos`, `branch` | `send-message` | Pauses sandbox | `15s` | `sessions`, `sandboxes` |
| `ona` | Ona (Gitpod) Connect `AgentService` (`app.ona.com/api`) | `ONA_API_KEY` (optional `ONA_AGENT_ID`, `ONA_PROJECT_ID`; machine options `agent_id`, `project_id`) | `StartAgent` + `SendToAgentExecution`: `project_id`, `environment_id`, `context_url`, `repo`, `repos`, `mode` (`execution`, `planning`) | `SendToAgentExecution` | `StopAgentExecution` | `15s` | `sessions` |
| `warp` | Warp Oz agent runs (`app.warp.dev/api/v1`) | `WARP_API_KEY` (optional `WARP_TEAM_UID`, `WARP_ENVIRONMENT_ID`; machine options `team_uid`, `environment_id`) | `POST /agent/runs`: `environment_id`, `mode` (`normal`, `plan`, `orchestrate`), `skill` | `followups` | `cancel` | `10s` | `sessions`, `environments`, `models` |
| `amp` | Amp External API v2 (`ampcode.com/api/v2`) | `AMP_API_KEY` (optional `AMP_PROJECT`) | `POST /threads`: `project`, `agent_mode`, `orb_size`, `orb_provider`, `orb_sandbox`, `space_id`, `labels` | `steer` message while working | Untrack only | `10s` | `sessions`, `projects` |
| `codegen` | Codegen API (`api.codegen.com`) | `CODEGEN_API_KEY`, `CODEGEN_ORG_ID` | `agent/run`: `repo_id`, `agent_type` (`codegen`, `claude_code`); `model` supported | `agent/run/resume` | Untrack only | `15s` | `sessions` |
| `kimi-agents` | Kimi Hosted Agents (`api.moonshot.ai/v1`, `kimi-api-version` header via `KIMI_API_VERSION`, default `2026-09-01-beta`) | `KIMI_API_KEY` (or an omp `moonshot` API key), `KIMI_AGENT_ID`, `KIMI_ENVIRONMENT_ID` | `POST /sessions` + `user.message`: `repo`, `repos`, `branch`, `mount_path`, `github_token_env`, `credential_id`, `account` | `user.message` | `user.interrupt` | `10s` | `sessions`, `agents`, `environments`, plus `accounts` on an omp key |

When a vendor state pauses for user input (idle thread or pending plan approval), the job transitions to `done` and `steer` reopens it. Collected pull request links appear in `pull_requests`, and `result` carries vendor extras such as Jules patches, OpenHands git changes, Ona outputs, and Amp usage.

### Self-hosted agent servers

Self-hosted backends are the only kinds that start a vendor CLI binary, either locally on the hub host or over SSH when the `machines.json` entry sets `sshHost`. The Supervisor speaks the agent's structured stdio protocol and never scrapes terminal output. These kinds must be configured in `machines.json`.

- **`acp`:** Any [Agent Client Protocol](https://agentclientprotocol.com) v1 agent over stdio. Known `options.agent` shortcuts: `grok` (`grok agent stdio`), `devin` (`devin acp`), `droid` (`droid exec --output-format acp`), `claude` (`claude-agent-acp`), `codex` (`codex-acp`), `gemini` (`gemini --acp`). Use `command` and `args` for any other ACP agent.
- **`grok-agent`:** Shorthand for `acp` running `grok agent stdio`. Set `auth_method: "grok.com"` and either log in on the host or point `GROK_AUTH_PROVIDER_COMMAND` in `env` at a token helper.
- **`codex-app-server`:** Drives `codex app-server` over JSON-RPC v2 (`turn/start`, `turn/steer`, `turn/interrupt`, `thread/unsubscribe`).

```json
{
	"build-grok": {
		"kind": "acp",
		"sshHost": "build-host",
		"home": "/home/me",
		"options": {
			"agent": "grok",
			"auth_method": "grok.com",
			"path": ["~/.local/bin"],
			"cwd": "~/work"
		}
	},
	"build-codex": {
		"kind": "codex-app-server",
		"sshHost": "build-host",
		"home": "/home/me",
		"options": {
			"approval_policy": "never",
			"sandbox": "workspace-write"
		}
	}
}
```

- **Shared machine options:** `agent` (ACP only) or `command` plus `args`, `path` (prepended to `PATH`), `env` (non-secret variables), `cwd` (default working directory; `~/` resolves against `home`; job `cwd` overrides it), `model`, `models` (selectors shown by `machines`), `poll_interval` (default `2s`), `idle_timeout` (default `30m`), `token_command`, and `token_env`.
- **ACP options:** `auth_method` (calls `authenticate` before the first session), `permissions` (`allow` default, or `reject`), `mode`, `effort` (`thought_level`), and `mcp_servers`. The Supervisor advertises no filesystem or terminal capability, so the agent uses its own tools and declines elicitations. Steering during an active turn queues the next prompt.
- **`codex-app-server` options:** `approval_policy` (default `never`), `sandbox` (default `workspace-write`), `effort`, `approvals` (`decline` default, or `accept`), and `login` (`api_key` or `chatgpt_tokens` paired with `token_command`, re-run on token refresh).
- **Per-launch tokens:** With `token_command` and `token_env`, the Supervisor runs `token_command` on the hub host on each start, parses a bare token or JSON (`access_token`, optional `account_id`, `plan_type`), and delivers it in `token_env` via the local environment or the first SSH stdin line, never on a command line. Nothing is persisted.
- **Effort and lifecycle:** Spawn `thinking` (or `model:level`) overrides machine `effort` (`turn/start` effort for Codex, `thought_level` for ACP agents that expose it; otherwise `status` includes `effort_note`). Self-hosted backends accept no spawn `options` keys. Processes stay warm between turns until `cancel`, deadline, or `idle_timeout`; a later `steer` or restart reconnects and resumes (`session/resume`, `session/load`, or `thread/resume`). Inventories: `sessions`, `models`, and `live`.

## Access policy

Without a policy file or machine `policy` blocks, every caller may use every tool and machine. Both `~/.omp/supervisor/policy.json` (or `SUPERVISOR_POLICY_FILE`) and `machines.json` are re-read on every call. If either file exists and fails to parse or validate, the Supervisor refuses every tool call until the file is fixed.

### Caller tokens and identity

`policy.json` maps named callers to SHA-256 digests of secret caller tokens (`printf %s "$TOKEN" | sha256sum`). Clients send their token in one of two ways:

- **`X-Supervisor-Caller-Token` header:** Set `SUPERVISOR_CALLER_TOKEN` or `caller_token` in `~/.omp/agent/supervisor-connection.json`. The `remote` and `cron` tools send it on every Supervisor call.
- **`Authorization` bearer header (`Authorization: Bearer`):** If `X-Supervisor-Caller-Token` is absent, a bearer token whose SHA-256 matches a caller identifies that caller. Listing a registry enrollment token's hash identifies clients that authenticate with it.

Requests without a recognized token are treated as `anonymous`. When `SUPERVISOR_MCP_AUTH` requires authentication, a recognized caller token also passes the `/mcp` bearer gate. Behind an MCP proxy or gateway, forward `X-Supervisor-Caller-Token` from the caller because identity is possession of the token, never the network hop. Treat caller tokens as secrets (`0600` files, private transport).

### Policy rules

Example `policy.json`:

```json
{
	"callers": {
		"ops": {
			"token_sha256": ["<sha256 of ops token>"]
		},
		"ci": {
			"token_sha256": ["<sha256 of ci token>"],
			"machines": ["build-box", "cursor"],
			"models": {
				"cursor": ["composer-2"],
				"*": ["@task", "anthropic/*"]
			},
			"ops": ["spawn", "status", "result", "events", "jobs", "machines", "models"],
			"tools": ["read", "grep", "glob", "find", "lsp"],
			"options": ["repo", "repos", "branch"]
		}
	},
	"anonymous": {
		"ops": ["machines", "status", "result"]
	}
}
```

Example machine `policy` block in `machines.json` (works on an SSH host, a backend entry, or the hub host's own ID with only `policy`):

```json
{
	"cursor": {
		"kind": "cursor",
		"policy": {
			"callers": ["ops", "ci"],
			"models": ["composer-2"],
			"options": ["repo", "branch"]
		}
	}
}
```

| Rule | Configured in | Behavior |
| --- | --- | --- |
| Machine access | Machine `policy.callers` (names, `*` for any named caller, `anonymous`) and caller `machines` (IDs or `*`/`?` globs) | Both must allow the launch. `machines` hides inaccessible targets, and `models`, `sessions`/`session`, and backend inventories on disallowed machines are refused. |
| Models | Machine `policy.models` and caller `models[<machine>]` (falling back to `models["*"]`) | Every applicable list must match. `@role` entries allow the role as configured on the destination; `provider/model` globs match the concrete model behind any route prefix. Explicit `fallback` entries must match concrete patterns even when a role is allowed. Unresolved roles run under the model guard. |
| Supervisor tools | Caller `ops` (tool names, `spawn` for `run`, `cron:<action>`) | `tools/list` hides unlisted tools and calls to them are refused. |
| Job tools | Machine `policy.tools` and caller `tools` | Acts as a cap. Requested `tools` must stay within every cap; omitting `tools` applies the intersection of all caps as `omp --tools`. |
| Backend options | Machine `policy.options` and caller `options` | Allowlist of spawn `options` keys. Omit `secret_env` and `github_token_env` to prevent callers from forwarding hub host variables to vendors. |
| Backend model IDs | Machine `policy.model_ids` | Maps a vendor model ID (or `default` for the vendor's default pick) to a `provider/model` policy ID. |

Omitted fields impose no restriction. An empty list allows nothing, except an empty `tools` cap, which is rejected as a configuration error. Schedules, crons, and continuations record the creating caller and re-check permissions at launch time; if that caller is later removed from `policy.json`, its stored launches are refused instead of falling back to `anonymous`.

## Model policy

### Automatic session policy forwarding

The `omp` client extension automatically forwards your session's model policy on every `spawn`, `schedule`, and `cron` (`create`, `update`, `run`) call via `caller_model_policy`. It reads:

- `modelPolicy` from your global `omp` settings (`mode`, `models` with allowed effort levels, `routes`, and `chainOnly`).
- `enabledModels` from your project or global `omp` settings (with non-glob entries resolved through the session's model registry).

`caller_model_policy` narrows launches to what your own `omp` session is permitted to run and never widens administrator rules in `policy.json` or `machines.json`. It applies whether or not `policy.json` exists.

### Modes and turning it off

`modelPolicy.mode` accepts three values on both the calling `omp` session and the destination host:

- `enforce` (default when `modelPolicy.models` is configured): refuses out-of-policy launches before starting the job and returns the reason along with the allowed roles and models.
- `report`: launches the job and records violations in `policy_violations` on `run`, `status`, and `result`.
- `off`: disables `modelPolicy` enforcement completely.

To turn off automatic model policy enforcement, set `modelPolicy.mode: off` in your `omp` settings or leave `modelPolicy` unconfigured. An older `omp` binary or host helper that does not support `omp models --policy --json` skips the destination check.

### Role resolution, routing, and model guard

Before launching on an `omp` host, the Supervisor queries `omp models --policy --json` on the destination (cached for 5 minutes; 1 minute on error) and checks `model` and `thinking` using the same rules as the `task` tool:

- Roles such as `@task` resolve against the destination's `modelRoles`. Omitting `model` runs the destination's `@default` role.
- Canonical `provider/id:level` selectors and explicit `fallback` entries are rewritten to the destination's configured route when the destination maps them.
- Child `omp` processes run with `OMP_MODEL_POLICY=enforce` so they apply the host policy to their own model switches.
- **`fallback` modes:** A concrete `model` defaults to `none` (no fallback chains; if another model answers, the model guard stops the job with `termination_reason` set to `model_guard` and exit code `125`). `chain` uses the destination's fallback chains (the default for roles and the default model). A comma-separated list of concrete `provider/model` selectors allows only those fallbacks in order.
- To keep a role on its configured model, pass `model: "@task", fallback: "none"`. This disables automatic fallback in the child. The separate model guard applies to concrete model IDs, not role names.

### Waiting for a provider retry

When an `omp` RPC worker announces a retry, Supervisor keeps the job running during the wait. `status` and `events` expose `retry_state` with the attempt, retry budget, delay, start time and sanitized error. The field returns to `null` when the wait ends.

The plugin notifies the parent of rate limits and other waits of at least a minute without releasing the job's result or its wave. The notification gives the next attempt time. The job deadline still applies: use `extend` if the worker needs more time, or `cancel` to stop it. Whether the worker waits for a quota reset depends on the destination's `omp` retry settings.

If normal retries run out and the provider gives a usable quota reset time, Supervisor can pause the job and resume the same session at most twice. Pauses survive a Supervisor restart. `retry_state.recoveryAttempt` identifies a pending recovery and `quota_recoveries` counts automatic resumptions. Recovery never extends the original deadline, raises the cost limit or undoes a cancellation.

### Model policy on agent backends

Agent backends participate in model rules through their model IDs:

- Map a vendor model ID (or `default` for the vendor's automatic model pick) to a policy ID using `policy.model_ids` in `machines.json`, for example `{"default": "openai/gpt-5.6"}`.
- Unmapped vendor IDs match as written (a slashless ID matches a literal trailing model name in a pattern).
- When a model rule applies, a backend launch whose default model is not mapped in `policy.model_ids` is refused.
- On `factory`, `options.reasoning_effort` counts as the launch effort for `modelPolicy` effort checks.

## Job tools, cost limits, and backend options

- **Tool allowlists (`tools`):** Pass `tools: ["read", "grep", "glob"]` on `remote` op `spawn` (MCP `run`) or `cron` to pass `omp --tools` to the child. Any `policy.json` `tools` or `machines.json` `policy.tools` caps narrow this list further, and continuations inherit the job's tool limit.
- **Cost budgets (`maxCost` / `max_cost`):** Pass a USD budget such as `"0.25"` on `spawn` or `cron` to pass `omp --max-cost`. A job that hits its budget exits with code `3` and status `error`.
- **Agent backend limits:** Cloud and self-hosted backends in this build have no per-job tool allowlist and refuse a `tools` restriction rather than silently ignoring it. `max_cost`, `continue`, and `yolo` apply to `omp` hosts only.
- **Backend `options`:** Pass vendor-specific keys inside the `options` object on `spawn`. Each backend validates keys against its allowlist (`backendSpawnOptions`) and refuses unknown keys or top-level copies of option keys. `omp` hosts refuse `options`.

## Cron and schedules

### One-shot follow-ups with `schedule`

Use `remote` op `schedule` (MCP tool `schedule`) to queue a prompt that starts when a target finishes (`done` or `error`). Canceling the target also cancels pending follow-ups.

- Schedules are persisted in `<SUPERVISOR_DATA_DIR>/schedules` and survive Supervisor restarts.
- `machine`, `cwd`, and `model` default to the target job's values (`thinking` inherits when `model` is inherited). `resume` defaults to `true` so the follow-up continues the target's `omp` session (`-r`).
- If the target job is already finished, the follow-up starts immediately. With `resume` enabled, a missing session fails the schedule instead of starting from scratch.
- Cancel a pending schedule with `remote` op `cancel` and `scheduleId: "sch_..."`.
- Pass `idempotency_key` (`idempotencyKey` in `remote`) to make retries safe: repeating the call returns the existing schedule instead of queueing a second follow-up (see [Idempotent launches and completion callbacks](#idempotent-launches-and-completion-callbacks)).

### Recurring jobs with `cron`

The plugin registers the `cron` tool and `/supervisor cron`. Each cron run is a regular Supervisor job with its own `omp` session, visible in `jobs` and readable via `result`. Definitions live under `<SUPERVISOR_DATA_DIR>/crons` and full reports under `crons/reports/<cron_id>/<job_id>.md`, so schedules keep running after `omp` exits and resume after Supervisor restarts. Replies come back as compact lines (one per cron or run, report previews cut to 200 characters); the raw reply stays in the tool result's details.

- **Schedule syntax:** `every 2m` or `every 1h30m` (minimum `1m`), `cron 0 9 * * 1-5` (5-field expression or `@hourly`, `@daily`, `@weekly`, `@monthly`), `at 2026-12-08T09:00:00Z`, `at 14:05`, or `in 2h`. Pass `tz` (IANA zone) for cron expressions and wall-clock times.
- **Per-run options:** `cwd`, `machine`, `model`, `thinking`, `fallback`, `maxTime` (default `30m`, max `24h`), `tools`, `maxCost`, and `yolo`.
- **Missed runs and retries:** An occurrence delayed past its grace window (half the period, clamped to `2m..2h`) runs once on recovery when `missed: "catch_up"` (default) or is skipped when `missed: "skip"`. A cron never overlaps itself. Failed runs retry `retries` times (`0..5`, default `1`) with backoff (`1m`, `4m`, `16m`, `1h`). At most `SUPERVISOR_CRON_MAX_CONCURRENT` (default `4`) cron runs execute concurrently.
- **Silent runs:** A run whose final message is `[SILENT]` (or starts or ends with that line) is recorded in history with status `silent` and not delivered.
- **Delivery targets (`deliver`):** Failed deliveries retry from a durable outbox (up to 6 attempts: `30s`, `2m`, `10m`, `30m`, `1h`). `${VAR}` references in `url` and `headers` expand from the Supervisor's environment so secrets stay out of cron files.
- **Management actions:** `create`, `list`, `get`, `history` (each run's job ID, report, and delivery results), `update`, `pause`, `resume`, `run` (immediate run), and `delete`.

| Type | Shorthand | Object fields | Behavior |
| --- | --- | --- | --- |
| `file` | `file` or `file:/abs/path` | `path`, `mode` (`append` or `overwrite`) | Appends or writes a Markdown report (default `crons/reports/<id>/deliveries.md`). |
| `agent` | `agent:self` or `agent:<id>` | `to`, `mode` (default `aside`) | Delivers to the creating session (`agent:self`), a registered session, or a running `sub_` job. |
| `webhook` | `webhook:<url>` | `url`, `headers` | Sends a JSON POST with `event: "cron.run"`, `title`, `text`, `report`, `status`, and IDs. |
| `email` | `email:<a@b,c@d>` | `to`, `subject`, `mailbox`, `url`, `headers` | Calls `send_email` via `url` or `SUPERVISOR_EMAIL_MCP_URL`. |
| `mcp` | Object only | `url`, `tool`, `arguments`, `headers` | Calls any streamable-HTTP MCP tool, substituting `{{title}}`, `{{text}}`, `{{report}}`, `{{status}}`, `{{name}}`, and `{{job_id}}`. |

Examples:

```text
/supervisor cron add every 1h --to agent:self --to file --tools web_search --max-cost 0.10 -- Check for new dependency releases and report items needing action.
/supervisor cron list
/supervisor cron history <id or name>
/supervisor cron pause <id or name>
/supervisor cron resume <id or name>
/supervisor cron run <id or name>
/supervisor cron rm <id or name>
```

## Registry, multi-host hubs, and auth

### Multi-host hub and client setup

Run one hub service and point other `omp` machines at it over a private network such as Tailscale or a private LAN. Never bind `0.0.0.0` on a host with a public interface.

1. On the hub, bind the service to a private address:

```text
/supervisor hub 100.x.y.z
```

This saves the listen host in `~/.omp/supervisor/plugin-hub.json`, restarts a plugin-managed service on that address (leaving externally managed services untouched), updates `~/.omp/agent/supervisor-connection.json`, and prints the client setup instructions. Restart `omp` on the hub afterwards. Run `/supervisor hub` with no argument to return to loopback. Hub-admin commands (`/supervisor hub` and `/supervisor target`) refuse to run on clients of a remote hub.

2. On each client machine, copy `~/.omp/supervisor/registry-token` from the hub to a private file (for example `~/.omp/supervisor/hub-token`, mode `0600`) and export `SUPERVISOR_URL` and `SUPERVISOR_TOKEN`:

```sh
export SUPERVISOR_URL=http://100.x.y.z:18200
export SUPERVISOR_TOKEN="$(cat ~/.omp/supervisor/hub-token)"
```

```powershell
$env:SUPERVISOR_URL = "http://100.x.y.z:18200"
$env:SUPERVISOR_TOKEN = (Get-Content "$HOME/.omp/supervisor/hub-token" -Raw).Trim()
```

Environment variables reach the `remote` and `cron` tools and agent registration. Putting `url` and `token` in `~/.omp/agent/supervisor-connection.json` also works: the plugin reads the file at session start and never exports it into `process.env`. Any client whose `SUPERVISOR_URL` differs from its local hub address skips local bootstrap.

### Authentication and token model

- **`/mcp` endpoint (`SUPERVISOR_MCP_AUTH`):** Defaults to `auto`, which requires `Authorization: Bearer <token>` whenever the listen host is not loopback, and rejects unauthenticated calls with HTTP 401. Set `required` or `off` to override. `/health` always stays open. Both registry enrollment tokens and configured `policy.json` caller tokens pass the bearer gate.
- **Two-tier registry tokens:** Registration is never anonymous. If `SUPERVISOR_REGISTRY_TOKEN` is unset, the hub generates a random enrollment token into `<SUPERVISOR_DATA_DIR>/registry-token` (`0600`). Enrollment tokens only register sessions; each registration mints a per-agent token for heartbeat, inbox, ack, and unregister calls. Tokens are compared in constant time and persisted only as SHA-256 hashes.
- **Rotation:** `SUPERVISOR_REGISTRY_TOKEN` accepts a comma-separated list (and merges lines from `SUPERVISOR_REGISTRY_TOKEN_FILE`). Add a new token alongside the old one, restart the hub, update clients, remove the old token, and restart again. Existing per-agent tokens stay valid throughout.
- **Hardening and limits:** Restrict registrations with `SUPERVISOR_REGISTRY_ALLOW_MACHINES` and `SUPERVISOR_REGISTRY_ALLOW_NAMES` (comma-separated globs), or disable registration with `SUPERVISOR_REGISTRY_DISABLED=1`. Built-in caps: 64 KiB request bodies, 32 KiB per prompt, 50 queued prompts per agent, 200 concurrent agents (`SUPERVISOR_REGISTRY_MAX_AGENTS`), and HTTP 429 rate limiting after 30 failed auth attempts in 5 minutes.

### Agent registration and standalone client

Interactive sessions register automatically through the plugin extension. For headless or script-managed RPC sessions on another host, run the bundled `plugins/supervisor/src/client/omp-supervisor-agent.mjs` with Node.js 18+ or Bun:

```sh
SUPERVISOR_URL=http://100.x.y.z:18200 \
SUPERVISOR_TOKEN="$(cat ~/.omp/supervisor/hub-token)" \
SUPERVISOR_MACHINE=mac-mini \
  node plugins/supervisor/src/client/omp-supervisor-agent.mjs \
  --name mac-mini:project --cwd ~/code/project
```

Flags: `--url`, `--token`, `--name`, `--machine`, `--cwd`, `--model`, `--prompt`, `--ttl`, `--yolo`, `--verbose`.

Registry HTTP endpoints under `/api/agents`:

| Endpoint | Auth | Purpose |
| --- | --- | --- |
| `POST /api/agents/register` | Enrollment bearer | Enroll a session and mint a one-time `agent_token`. |
| `POST /api/agents/{id}/heartbeat` | Agent bearer | Keep registration live and update `host`, `model`, `title`, `cwd`, `session_id`, `busy`, and `turn_ended_at`. |
| `GET /api/agents/{id}/inbox?wait=25` | Agent bearer | Long-poll (max `60s`) for queued prompts. |
| `POST /api/agents/{id}/ack` | Agent bearer | Report delivery result or error. |
| `POST /api/agents/{id}/unregister`, `DELETE /api/agents/{id}` | Agent bearer | Graceful disconnect. |

Registrations persist under `<SUPERVISOR_DATA_DIR>/agents/`. Without a heartbeat within `ttl_seconds` (default `90`, range `15..900`), an agent becomes `stale` and is removed 10 minutes later.

## Configuration reference

### Core server, policy, and client environment variables

| Variable | Default | Scope | Description |
| --- | --- | --- | --- |
| `FASTMCP_HOST` | `127.0.0.1` | Server | Listen address for the Supervisor binary. |
| `FASTMCP_PORT` | `8000` | Server | Listen port when running the binary directly. |
| `SUPERVISOR_PORT` | `18200` | Plugin | Port used when the plugin bootstraps the local hub. |
| `SUPERVISOR_DATA_DIR` | `~/.omp/supervisor` | Server, plugin | Directory for jobs, logs, schedules, crons, agents, and `registry-token`. |
| `SUPERVISOR_MACHINE` | OS hostname, then `supervisor-local` | Server, client | Local machine ID in `machines` and default reported machine alias. |
| `OMP_BIN`, `OMP_PATH` | `~/.local/bin/omp`, then `PATH`, `/usr/local/bin`, `/usr/bin` | Server, client | Path to the `omp` executable used for jobs. |
| `OMP_SESSIONS_DIR` | `~/.omp/agent/sessions` | Server | Directory scanned by `sessions` and `session`. |
| `SUPERVISOR_MCP_AUTH` | `auto` | Server | `/mcp` bearer gate: `auto` (required off loopback), `required`, or `off`. |
| `SUPERVISOR_POLICY_FILE` | `~/.omp/supervisor/policy.json` | Server | Path to the access policy file. |
| `SUPERVISOR_REMOTE_MACHINES_FILE` | `~/.omp/supervisor/machines.json` | Server, plugin | Path to the launch machines allowlist. |
| `SUPERVISOR_AUTH_BROKER_URL`, `OMP_AUTH_BROKER_URL` | omp's `auth.broker.url`, else `http://127.0.0.1:8765` when a broker bearer exists | Server | omp auth broker serving omp logins to `devin`, `factory`, and `kimi-agents`. |
| `SUPERVISOR_AUTH_BROKER_TOKEN`, `OMP_AUTH_BROKER_TOKEN` | omp's `auth.broker.token` | Server | omp auth broker bearer token. |
| `SUPERVISOR_AUTH_BROKER_TOKEN_FILE` | `~/.omp/auth-broker.token` | Server | File holding the omp auth broker bearer token. |
| `SUPERVISOR_RPC_EXIT_GRACE_SECONDS` | `60` | Server | Seconds (`1..3600`) after stdin EOF before signaling an RPC child. |
| `SUPERVISOR_REGISTRY_TOKEN` | Generated file | Server | Comma-separated enrollment tokens. |
| `SUPERVISOR_REGISTRY_TOKEN_FILE` | `<data>/registry-token` | Server, plugin | File with enrollment tokens (one per line), merged with env tokens. |
| `SUPERVISOR_REGISTRY_ALLOW_MACHINES` | Any | Server | Comma-separated glob allowlist for registered `machine` names. |
| `SUPERVISOR_REGISTRY_ALLOW_NAMES` | Any | Server | Comma-separated glob allowlist for registered agent names. |
| `SUPERVISOR_REGISTRY_MAX_AGENTS` | `200` | Server | Maximum concurrent agent registrations. |
| `SUPERVISOR_REGISTRY_DISABLED` | Unset | Server | Set to `1` to return HTTP 503 on all `/api/agents` endpoints. |
| `SUPERVISOR_CRON_MAX_CONCURRENT` | `4` | Server | Maximum concurrent cron runs (`1..64`). |
| `SUPERVISOR_CRON_TICK_SECONDS` | `15` | Server | Cron scheduler tick interval in seconds (`1..3600`). |
| `SUPERVISOR_EMAIL_MCP_URL` | Unset | Server | Email MCP endpoint for `email:` cron delivery targets. |
| `SUPERVISOR_EMAIL_MCP_HEADERS` | Unset | Server | JSON object of extra HTTP headers for `SUPERVISOR_EMAIL_MCP_URL`. |
| `SUPERVISOR_EMAIL_MCP_SERVER` | `email` | Server | Server name for code-mode email gateways. |
| `SUPERVISOR_CAPTURE_COALESCE_MS` | `1000` | Server | Coalescing window in ms (`0..60000`; `0` keeps byte-exact logs). |
| `SUPERVISOR_CAPTURE_COMPRESS` | On | Server | Set to `0`, `false`, `off`, or `no` to keep finished captures uncompressed. |
| `SUPERVISOR_CAPTURE_ARCHIVE_TARGET` | Unset | Server | Optional `user@host:/abs/path` destination for acknowledged captures. |
| `SUPERVISOR_CAPTURE_ARCHIVE_RETENTION_DAYS` | `30` | Server | Days (`1..365`) to retain archived captures before cleanup. |
| `SUPERVISOR_CAPTURE_FORBIDDEN` | Unset | Server | Path subtree blocked from capture archiving. |
| `SUPERVISOR_PUBLIC_BASE_URL` | Unset | Server | Public base URL for webhook answer callbacks. |
| `SUPERVISOR_COMPLETION_WEBHOOKS` | Unset | Server | JSON array of opt-in `grok-*` webhook peers. |
| `SUPERVISOR_CALLBACK_WEBHOOKS` | Unset | Server | JSON array of other completion targets, each with `id`, `name`, `url` and `key`. |
| `SUPERVISOR_URL` | Connection file, then local hub | Client | Hub base URL. |
| `SUPERVISOR_TOKEN` | Connection file, then local token | Client | Hub enrollment token. |
| `SUPERVISOR_CALLER_TOKEN` | Connection file `caller_token` | Client | Secret token sent in `X-Supervisor-Caller-Token` for `policy.json`. |
| `SUPERVISOR_MCP_URL` | `supervisor.mcpUrl`, then `<url>/mcp` | Client | Override MCP endpoint for `remote` and `/supervisor`. |
| `SUPERVISOR_BOOTSTRAP` | On | Plugin | Set to `0` to disable automatic binary download and local hub startup. |
| `SUPERVISOR_AGENT_FORCE` | Off | Client | Set to `1` to enable bootstrap and registration in headless sessions. |
| `SUPERVISOR_AGENT_NAME` | `<machine>:<cwd>` | Client | Default agent display name. |
| `SUPERVISOR_TTL_SECONDS` | `90` | Client | Registration heartbeat TTL in seconds (`15..900`). |
| `SUPERVISOR_AGENT_MODEL` | Unset | Standalone client | Default `--model` for `omp-supervisor-agent.mjs`. |
| `SUPERVISOR_AGENT_VERBOSE` | Off | Standalone client | Set to `1` for verbose logging in `omp-supervisor-agent.mjs`. |

### Cloud backend environment variables

Every key variable except `DEVIN_API_KEY` supports a `<VAR>_FILE` counterpart that is re-read on every request.

| Backend | Credential variables | Optional variables |
| --- | --- | --- |
| `devin` | `DEVIN_API_KEY` (or `DEVIN_SESSION_TOKEN`, `DEVIN_SESSION_TOKEN_FILE`, or the omp `devin` login with a `machines.json` entry) | `DEVIN_ORG_ID`, `DEVIN_DEFAULT_MODE`, `DEVIN_MAX_ACU_LIMIT`, `DEVIN_API_URL`, `DEVIN_POLL_INTERVAL` (`15s`) |
| `cursor` | `CURSOR_API_KEY`, `CURSOR_API_KEY_FILE` | `CURSOR_API_URL`, `CURSOR_POLL_INTERVAL` (`10s`) |
| `grok-cloud` | `GROK_CLOUD_API_KEY`, `GROK_CLOUD_API_KEY_FILE` | `GROK_CLOUD_API_URL`, `GROK_CLOUD_POLL_INTERVAL` (`10s`) |
| `factory` | `FACTORY_API_KEY`, `FACTORY_API_KEY_FILE` (or the omp `factory-droid` login with a `machines.json` entry) | `FACTORY_ORG_ID`, `FACTORY_API_URL`, `FACTORY_POLL_INTERVAL` (`5s`), `FACTORY_APPROVAL_POLICY` (`read-only`) |
| `jules` | `JULES_API_KEY`, `JULES_API_KEY_FILE` | `JULES_API_URL`, `JULES_POLL_INTERVAL` (`15s`) |
| `copilot` | `COPILOT_AGENT_TOKEN`, `COPILOT_AGENT_TOKEN_FILE` | `COPILOT_AGENT_API_URL`, `COPILOT_AGENT_POLL_INTERVAL` (`20s`) |
| `openhands` | `OPENHANDS_API_KEY`, `OPENHANDS_API_KEY_FILE` | `OPENHANDS_API_URL`, `OPENHANDS_POLL_INTERVAL` (`15s`) |
| `ona` | `ONA_API_KEY`, `ONA_API_KEY_FILE` | `ONA_AGENT_ID`, `ONA_PROJECT_ID`, `ONA_API_URL`, `ONA_POLL_INTERVAL` (`15s`) |
| `warp` | `WARP_API_KEY`, `WARP_API_KEY_FILE` | `WARP_TEAM_UID`, `WARP_ENVIRONMENT_ID`, `WARP_API_URL`, `WARP_POLL_INTERVAL` (`10s`) |
| `amp` | `AMP_API_KEY`, `AMP_API_KEY_FILE` | `AMP_PROJECT`, `AMP_API_URL`, `AMP_POLL_INTERVAL` (`10s`) |
| `codegen` | `CODEGEN_API_KEY`, `CODEGEN_API_KEY_FILE`, `CODEGEN_ORG_ID` | `CODEGEN_API_URL`, `CODEGEN_POLL_INTERVAL` (`15s`) |
| `kimi-agents` | `KIMI_API_KEY`, `KIMI_API_KEY_FILE` (or an omp `moonshot` API key), `KIMI_AGENT_ID`, `KIMI_ENVIRONMENT_ID` | `KIMI_API_URL`, `KIMI_API_VERSION` (`2026-09-01-beta`), `KIMI_POLL_INTERVAL` (`10s`) |

### `machines.json` fields

`machines.json` is a JSON object keyed by exact machine ID.

| Field | Applies to | Description |
| --- | --- | --- |
| `sshHost`, `command`, `home` | SSH `omp` host | Required for SSH targets. `sshHost` is the SSH destination, `command` runs `omp-rpc-host.mjs`, and `home` is the default `cwd`. |
| `kind` | Backend | Omit or set `"omp"` for SSH `omp` hosts; otherwise set a cloud or self-hosted backend kind. |
| `options` | Backend | Kind-specific machine defaults (never store raw secrets; use `*_env` or `*_file` keys). |
| `sshHost`, `home` | Self-hosted backend | Optional for `acp`, `grok-agent`, and `codex-app-server` to run the agent over SSH instead of locally. |
| `default` | Any | Boolean; at most one entry may set `true` to handle launches that omit `machine`. |
| `description`, `hostname`, `platform`, `architecture` | Any | Optional metadata returned by `machines` (`platform`: `linux`, `darwin`, `win32`; `architecture`: `arm64`, `x64`). |
| `proxyCommand`, `factoryComputer`, `sshOptions` | SSH `omp` host | Optional SSH relay settings (`proxyCommand` and `factoryComputer` are mutually exclusive). |
| `policy` | Any (including local hub ID) | Machine access policy (`callers`, `models`, `tools`, `options`, `model_ids`). |

## Troubleshooting

- **Check service health first:** Run `/supervisor status` in `omp`. It reports the mode, URL and MCP endpoint sources, health check, `/mcp` auth state, token source, registered agent ID, and active job tracker. Local plugin service logs live at `~/.omp/supervisor/plugin-service.log`.
- **Plugin says it is inactive:** A standalone copy exists at `~/.omp/agent/extensions/supervisor-agent.js`. Remove that file to use the plugin, or uninstall the plugin to use the standalone copy.
- **HTTP 401 on `/mcp`:** Non-loopback hubs require a bearer token under default `SUPERVISOR_MCP_AUTH=auto`. Verify `SUPERVISOR_TOKEN` matches the hub's `~/.omp/supervisor/registry-token` (or that `SUPERVISOR_CALLER_TOKEN` matches a `policy.json` digest) and restart `omp`.
- **Every Supervisor tool call is refused with a parse error:** If `~/.omp/supervisor/policy.json` or `machines.json` exists but contains invalid JSON, unknown fields, duplicate token hashes, or an empty `tools` cap, the Supervisor fails closed until the file is corrected.
- **Launch refused by `modelPolicy` or stopped with `model_guard` (exit code `125`):** Check the allowed roles and models printed in the error, or run `remote` op `models`. To allow host fallback chains for a concrete model, pass `fallback: "chain"` or an explicit comma-separated fallback list. To disable `modelPolicy` enforcement, set `modelPolicy.mode: off` in `omp` settings.
- **`/supervisor target add` fails over SSH:** Confirm `ssh -o BatchMode=yes <sshHost> echo ok` succeeds without a passphrase prompt, that `node` 18+ is on `PATH` for non-interactive shells, and that `omp` is installed on the target. On Windows targets, enable OpenSSH Server and add your public key to `authorized_keys`.
- **Cannot steer a running job:** Mid-run steering requires an RPC job whose hub has not restarted, or a backend advertising `capabilities.backend.steer: true`. For a print-mode job or a job after hub restart, wait for it to finish and send `steer` to continue its session, or queue a follow-up with `schedule`.
- **Updated extension behavior is missing or `aside` delivery is rejected:** Quit and resume your `omp` session so `omp` loads the updated extension code. `/reload-plugins` does not reload extension code.

## Build from source and license

Build the server binary with Go from the vendored source directory:

```sh
cd plugins/supervisor/src
go build -o supervisor .
```

Licensed under the [MIT License](LICENSE). Release binaries on the [releases](https://github.com/Xytronix/omp-supervisor/releases) page are built from the source in this repository.

### Building the TypeScript clients

Released clients ship as self-contained JavaScript. Installing the plugin or copying a client needs no compiler or npm dependencies.

Edit the sources under `plugins/supervisor/client/`. From `plugins/supervisor`, run:

```sh
npm ci
npm run build:client
npm run check:client
npm run test:client
```

The tests require Bun. The check compiles the sources and fails if any checked-in output differs. Commit the generated JavaScript alongside source changes.

| Source | Shipped JavaScript |
| --- | --- |
| `client/supervisor-agent.ts` | `extensions/supervisor-agent.js` and `src/client/supervisor-agent.extension.js` |
| `client/omp-supervisor-agent.mts` | `src/client/omp-supervisor-agent.mjs` |
| `client/omp-rpc-host.mts` | `src/client/omp-rpc-host.mjs` |

The build bundles local modules in memory using esbuild. Keep external runtime imports limited to Node built-ins so each file can still be deployed individually. The capability modules also pass a separate strict TypeScript check.

## Explicit peer consultations

Set `SUPERVISOR_ACCEPT_ASKS=1` on a receiving interactive OMP client before startup to advertise the `ask` capability and register `supervisor_answer`. The default is off. Choose a peer you trust to receive the question. The Go hub uses its existing agent queue and starts no additional service for registered consultations.

Call the hub's `prompt` with an exact registered agent ID, agent source and your actual sender session ID.

```json
{
  "agent_id": "agt_REPLACE_WITH_EXACT_ID",
  "sender_session_id": "YOUR_SESSION_ID",
  "source": { "kind": "agent", "from": "reviewer" },
  "mode": "ask",
  "text": "Which tests passed?",
  "wait_for": "ack",
  "wait_seconds": 10
}
```

The receiving agent explicitly calls `supervisor_answer({ id, text })` using the delivery ID shown in its message. The bridge never forwards the whole turn as the peer reply. Ordinary agent messages still acknowledge delivery without returning an answer. A client can hold up to 64 pending questions per session. Ending the session clears unanswered client requests.

If the response is queued or delivered, call `agent` with the same agent_id and the returned delivery_id as request_id. An acked request contains result. Lookup is limited to retained deliveries. Sending another prompt creates a separate delivery. The existing Grok webhook still uses its own request_id and grok_asks service. Model consultations through Fabric and OMP are independent of both hub paths.
