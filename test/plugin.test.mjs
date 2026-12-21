// RED tests for docs/specs/plugin-publico.md ("Criteria of done", item 1).
// The plugin does not exist yet: every behavioral test below FAILS today with
// "plugin entry (index.ts) does not exist or does not load" and turns green
// once the spec is implemented. Nothing here touches network, SSH, Docker or
// a running OpenCode: temporary dirs only, plus a stub for @opencode/plugin.
//
// FIXED PUBLIC INTERFACE (asserted below; the implementation must keep it):
// - package.json: name "opencode-session-messages", "type": "module",
//   exports "." -> "./index.ts" (server) and "./tui" -> "./tui.tsx",
//   dependency "@opencode/plugin", license "MIT".
// - index.ts default export: { id: "opencode-session-messages", setup(ctx) };
//   setup returns a dispose function (idempotent, never throws).
// - Tools registered through ctx.tool.transform((editor) => editor.add(...)):
//     session_list: no args -> { content } listing live sessions
//     session_send: { to, text } -> { content }; throws Error citing the
//       recipient on rejection. Extra argument keys are ignored.
// - ctx.options (all optional, injected by tests):
//     stateDir: string  - state root (default ~/.local/state/opencode-session-messages)
//     machine: string   - local machine label (default "local")
//     remote: { name: string, command: string[] } | undefined - when absent
//       the plugin is local only and never spawns anything
//     intervalMs: number - watchdog period (default 15000)
//     schedule: (fn, ms) => cancel - injectable scheduler (default setInterval);
//       the watchdog fn is async and the tests await its result
//   Env fallback: SESSION_MESSAGES_STATE_DIR and SESSION_MESSAGES_MACHINE
//   (options beat env, env beats the default).
// - ctx shape (OpenCode V2): ctx.session.get({ sessionID }),
//   ctx.session.synthetic({ id, sessionID, text, metadata }),
//   ctx.tool.transform, ctx.event.subscribe (optional). Delivery is ALWAYS
//   session.synthetic; session.prompt is never called.
// - State layout under stateDir (dirs 0700, files 0600):
//     sessions/<sessionID>.json        { pid, directory, title, updatedAt, parentID }
//     inbox/<sessionID>/<msgid>.json   { from, fromTitle, text, createdAt, machine? }
//     bridge/out/<msgid>.json          wire message queued for the remote machine
//     bridge/processed/<msgid>.json    received-message markers (dedup)
//   Safe id everywhere (filename too): /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/.
//   Live = pid exists AND updatedAt younger than 2 minutes; parentID non-null
//   (subagent) is never a window.
// - Delivery claim: rename to <file>.claim-<pid>-<random>; a dead-pid claim is
//   recovered and delivered exactly once, a live-pid claim is never stolen.
// - Delivered text starts with the fixed marker "[session-messages] ", says
//   the message comes from another agent session, is NOT the user and approves
//   nothing, carries the sender title + id and the FULL message text.
//   metadata: { source: "opencode-session-messages", from: <sender id> }.
// - Bridge entry: bridge.js at the package root, plain .js/.mjs only (it and
//   whatever it imports run with plain `node` from inside node_modules), no
//   flags needed. Protocol is JSON over stdin/stdout:
//     input  { machine, windows: [...], messages: [...], acks: [...] }
//     output { windows: [...], messages: [...], confirmed: [<id>...] }
//   Wire window: { id, title, directory, updatedAt }.
//   Wire message: { id, to, from, fromTitle, text, createdAt }.
//   The bridge validates its input (object, windows/messages arrays, message
//   fields) and exits nonzero on malformed input; invalid single message
//   entries are skipped, not fatal. It applies received messages prefixing
//   "from" with input.machine (the sender-side machine label) and drops
//   bridge/out/<id>.json for every acked id.
// - Remote ids are shown and sent as "<remote.name>:<sessionID>"; messages
//   received from a remote get their "from" prefixed with remote.name by the
//   plugin side (prefixing happens on the receiving side, with the
//   sender-side machine label).
// - The bridge ALSO stores the windows that arrive in input.windows (labeled
//   with input.machine) so the PEER machine can list the initiator's sessions
//   and reply, even when the peer has no `remote` configured. A
//   machine-prefixed recipient resolves against those stored windows and the
//   reply queues under bridge/out; the initiator picks it up on its next
//   exchange. Stored windows expire when the initiator stops renewing them
//   (stale updatedAt drops out of the listing).
// - TUI signal: index.ts exports markVisible(stateDir, sessionID | null) and
//   clearVisible(stateDir). The signal file is open/<process.pid>.json =
//   { sessionID, updatedAt }, atomic, 0600, dir 0700; the TUI (tui.tsx) writes
//   it every 2 s from ui.router.current() and clears it on exit. The SERVER
//   (the TUI's child) reads open/<process.ppid>.json: a fresh signal (< 2 min)
//   adopts that session at the end of setup and on every round, registering
//   and delivering WITHOUT any tool call; a child session adopts its parent;
//   a switch removes the previously adopted record; a null, stale, or absent
//   signal changes nothing and never crashes.
// - Crash window between the inbox write and the processed marker
//   (applyIncomingMessages): a repeated bridge exchange must not resurrect a
//   message that was already delivered (the delivery itself must make the
//   message durably processed), and every delivery attempt for one message
//   shares a single stable synthetic id.
// - Claim recovery by two instances racing on the same dead-pid claim
//   delivers exactly once (the abandoned claim is re-claimed by rename
//   before delivery).
// - The bridge OUT queue is per DESTINATION pair. The pair identity is the
//   `machine` of the exchange payload: the bridge returns only the queued
//   messages destined to the exchanging machine, and acks only remove queued
//   messages destined to it (an ack carrying foreign ids deletes nothing of
//   another pair). Machine-prefixed recipients ("machine:session") resolve
//   against the stored peer windows; whoever can run the bridge command is
//   already trusted by the transport (SSH) — that trust note belongs to the
//   README, not to code.
// - When the visible signal goes NULL or is REMOVED, the session the screen
//   adopted stops being listed and served: the instance removes its OWN
//   record for the adopted session only. A session registered through another
//   path (tool/event) is never unlisted this way, and a record owned by
//   another live instance (different pid) is never deleted. A stale signal
//   keeps the original behavior (no change).
// - Delivery x marker: if writing the processed marker fails after a
//   successful synthetic, the claim file is NOT removed (the delivery stays
//   claimed and the peer retries). A repeated bridge exchange must not
//   resurrect the message under a NEW id: every delivery attempt for one
//   message shares a single stable synthetic id, including recovery of a
//   claim left by a crash right after session.synthetic.
import { registerHooks } from "node:module"
import { spawn } from "node:child_process"
import {
  chmodSync,
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs"
import os from "node:os"
import path from "node:path"
import { fileURLToPath } from "node:url"
import { after, test } from "node:test"
import assert from "node:assert/strict"

// Stub for @opencode/plugin: the check runs without the package. Registered
// before the dynamic import of the plugin below.
const STUB_PLUGIN = `
const Plugin = {
  define: (definition) => definition,
};
export { Plugin };
export default Plugin;
`

registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === "@opencode/plugin") {
      return {
        url: `data:text/javascript,${encodeURIComponent(STUB_PLUGIN)}`,
        shortCircuit: true,
      }
    }
    return nextResolve(specifier, context)
  },
})

// --- plugin under test --------------------------------------------------------

const load = async () => {
  try {
    return { mod: await import(new URL("../index.ts", import.meta.url).href) }
  } catch (erro) {
    return { erro }
  }
}
const loaded = await load()
const plugin = loaded.mod

function exigirPlugin() {
  if (!plugin) {
    assert.fail(
      `plugin entry (index.ts) does not exist or does not load: ${String(
        (loaded.erro && loaded.erro.message) ?? loaded.erro,
      )}`,
    )
  }
}

// --- temporary homes: NEVER the real HOME -------------------------------------

const CASAS = []
const ORIGINAL = {
  HOME: process.env.HOME,
  SESSION_MESSAGES_STATE_DIR: process.env.SESSION_MESSAGES_STATE_DIR,
  SESSION_MESSAGES_MACHINE: process.env.SESSION_MESSAGES_MACHINE,
}

const rejections = []
process.on("unhandledRejection", (reason) => rejections.push(reason))

const LIVE_CHILDREN = []

after(() => {
  for (const child of LIVE_CHILDREN) {
    try {
      child.kill("SIGKILL")
    } catch {
      /* already gone */
    }
  }
  for (const [key, value] of Object.entries(ORIGINAL)) {
    if (value === undefined) delete process.env[key]
    else process.env[key] = value
  }
  for (const casa of CASAS) rmSync(casa, { recursive: true, force: true })
})

const listing = (dir) => {
  try {
    return readdirSync(dir, { recursive: true }).sort()
  } catch {
    return []
  }
}

const FRESH = () => Date.now() - 10_000
const STALE = () => Date.now() - 3 * 60_000

/** pid of an already reaped process: certainly gone. */
async function deadPid() {
  const child = spawn("sleep", ["60"], { stdio: "ignore" })
  const pid = child.pid ?? -1
  child.kill("SIGKILL")
  await new Promise((resolve) => {
    if (child.exitCode !== null || child.signalCode !== null) return resolve()
    child.once("exit", () => resolve())
  })
  assert.ok(pid > 0, "could not create the dead test process")
  return pid
}

/** pid of a process that STAYS alive during the test (killed in after()). */
function liveForeignPid() {
  const child = spawn("sleep", ["120"], { stdio: "ignore" })
  assert.ok((child.pid ?? 0) > 0, "could not create the foreign live process")
  LIVE_CHILDREN.push(child)
  return child.pid
}

/** Session record as another instance would have written it. */
function writeRecord(stateDir, id, over = {}) {
  const dir = path.join(stateDir, "sessions")
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  chmodSync(dir, 0o700)
  const record = {
    pid: process.pid,
    directory: path.join(os.tmpdir(), `osm-dir-${id}`),
    title: `Window ${id}`,
    updatedAt: FRESH(),
    parentID: null,
    ...over,
  }
  writeFileSync(path.join(dir, `${id}.json`), JSON.stringify(record), { mode: 0o600 })
}

function writeInboxMessage(stateDir, to, message, name = "msg-planted.json") {
  const dir = path.join(stateDir, "inbox", to)
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  chmodSync(dir, 0o700)
  writeFileSync(path.join(dir, name), JSON.stringify(message), { mode: 0o600 })
}

/**
 * The TUI's signal file as the SERVER sees it: open/<ppid>.json. In production
 * the TUI (the server's parent) writes its own pid; in this in-process test
 * the file is written at the plugin's ppid directly.
 */
function writeSignal(stateDir, sessionID, over = {}) {
  const dir = path.join(stateDir, "open")
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  chmodSync(dir, 0o700)
  writeFileSync(
    path.join(dir, `${process.ppid}.json`),
    JSON.stringify({ sessionID, updatedAt: over.stale ? STALE() : Date.now() }),
    { mode: 0o600 },
  )
}

/** Queued wire messages under bridge/out, whatever sublayout the queue uses. */
function outMessages(stateDir) {
  const out = path.join(stateDir, "bridge", "out")
  let entries
  try {
    entries = readdirSync(out, { recursive: true })
  } catch {
    return []
  }
  const messages = []
  for (const entry of entries) {
    if (!entry.endsWith(".json")) continue
    try {
      const message = JSON.parse(readFileSync(path.join(out, entry), "utf8"))
      if (message && typeof message.id === "string") messages.push(message)
    } catch {
      /* unreadable entry ignored */
    }
  }
  return messages
}

// --- fake ctx assembly ---------------------------------------------------------

/** Script standing in for the far side of remote.command (a mini bridge). */
const FAKE_REMOTE = `
import { writeFileSync } from "node:fs";
let raw = "";
process.stdin.on("data", (chunk) => (raw += chunk));
process.stdin.on("end", () => {
  const dump = process.argv[2];
  try {
    const input = JSON.parse(raw);
    if (dump) writeFileSync(dump, JSON.stringify(input) + "\\n", { flag: "a" });
    const out = {
      windows: [
        { id: "ses_far", title: "Far Window", directory: "/tmp/far", updatedAt: Date.now() },
      ],
      messages: [
        {
          id: "m_far_1",
          to: "ses_local",
          from: "ses_far",
          fromTitle: "Far Window",
          text: "MESSAGE-FROM-REMOTE",
          createdAt: Date.now(),
        },
      ],
      confirmed: (Array.isArray(input.messages) ? input.messages : []).map((m) => m.id),
    };
    process.stdout.write(JSON.stringify(out));
  } catch {
    process.exit(1);
  }
});
`

function makeRemote(name, extraArg) {
  const home = mkdtempSync(path.join(os.tmpdir(), "osm-remote-"))
  CASAS.push(home)
  const script = path.join(home, "fake-bridge.mjs")
  writeFileSync(script, FAKE_REMOTE)
  const dump = path.join(home, "fake-inputs.jsonl")
  return {
    remote: { name, command: ["node", script, ...(extraArg ? [dump] : [])] },
    dump,
    home,
  }
}

/** Lines of fake-remote input dumps, oldest first. */
function dumpLines(dump) {
  try {
    return readFileSync(dump, "utf8").trim().split("\n").filter(Boolean).map((l) => JSON.parse(l))
  } catch {
    return []
  }
}

async function ambience(over = {}) {
  exigirPlugin()
  const home = mkdtempSync(path.join(os.tmpdir(), "osm-home-"))
  CASAS.push(home)
  process.env.HOME = home
  if (over.envStateDir !== undefined) process.env.SESSION_MESSAGES_STATE_DIR = over.envStateDir
  else delete process.env.SESSION_MESSAGES_STATE_DIR
  if (over.envMachine !== undefined) process.env.SESSION_MESSAGES_MACHINE = over.envMachine
  else delete process.env.SESSION_MESSAGES_MACHINE

  let stateDir = over.stateDir
  if (stateDir === undefined && over.envStateDir === undefined && !over.useDefaultState) {
    stateDir = mkdtempSync(path.join(os.tmpdir(), "osm-state-"))
    CASAS.push(stateDir)
  }
  if (stateDir !== undefined && over.loose) chmodSync(stateDir, 0o777)

  const fichas = new Map(Object.entries(over.sessions ?? {}))
  const tools = new Map()
  const triggers = []
  const periods = []
  const synthetics = []
  const attempts = []
  const prompts = []
  let cancelled = 0

  const infoOf = (sessionID) => {
    const ficha = fichas.get(sessionID) ?? {}
    return {
      id: sessionID,
      title: `Window ${sessionID}`,
      parentID: null,
      location: { directory: home },
      ...ficha,
    }
  }

  const ctx = {
    location: { directory: home },
    options: {
      ...(stateDir !== undefined ? { stateDir } : {}),
      ...(over.machine !== undefined ? { machine: over.machine } : {}),
      ...(over.remote !== undefined ? { remote: over.remote } : {}),
      ...(over.intervalMs !== undefined ? { intervalMs: over.intervalMs } : {}),
      schedule: (fn, ms) => {
        triggers.push(fn)
        periods.push(ms)
        return () => {
          cancelled++
        }
      },
    },
    event: {
      subscribe: async () => ({
        async *[Symbol.asyncIterator]() {
          await new Promise(() => {})
        },
      }),
    },
    tool: {
      transform: async (cb) => {
        cb({
          add: (definition) => {
            tools.set(String(definition?.name), definition)
          },
        })
        return { dispose: async () => {} }
      },
    },
    session: {
      get: async ({ sessionID }) => infoOf(String(sessionID)),
      synthetic: async (request) => {
        // Like the real server: the same id is not injected twice. Tests can
        // disable the dedup (over.noDedup) to observe raw delivery attempts.
        attempts.push(request)
        const id = typeof request?.id === "string" ? request.id : undefined
        if (!over.noDedup && id !== undefined) {
          if (seenIds.has(id)) return { ...request, duplicate: true }
          seenIds.add(id)
        }
        // Fault-injection point: runs inside the fake synthetic, before the
        // plugin continues with its post-delivery work (marker, claim cleanup).
        over.onSynthetic?.(request)
        synthetics.push(request)
        return { id: "msg_synthetic", sessionID: request?.sessionID, ...request }
      },
      // If the plugin uses this, the test fails: a message never becomes user
      // speech.
      prompt: async (...args) => {
        prompts.push(args)
        return {}
      },
    },
  }
  const seenIds = new Set()

  const dispose = await plugin.default.setup(ctx)
  const stateDirResolved = () =>
    stateDir ?? path.join(home, ".local", "state", "opencode-session-messages")

  return {
    home,
    stateDir,
    stateDirResolved,
    tools,
    triggers,
    periods,
    get cancelled() {
      return cancelled
    },
    synthetics,
    attempts,
    prompts,
    dispose: async () => {
      if (typeof dispose === "function") await dispose()
    },
  }
}

/** Runs one registered tool with a fake ToolContext. */
async function exec(a, name, args, de = {}) {
  const definition = a.tools.get(name)
  if (!definition || typeof definition.execute !== "function") {
    assert.fail(`the tool ${name} was not registered by the plugin`)
  }
  const toolCtx = {
    sessionID: de.sessionID ?? "ses_me",
    messageID: "msg_test",
    agent: "build",
    directory: de.directory ?? a.home,
    worktree: a.home,
    abort: new AbortController().signal,
    signal: new AbortController().signal,
    metadata: () => {},
    ask: async () => {},
  }
  return await definition.execute(args, toolCtx)
}

const contentOf = (answer) => String(answer?.content ?? "")

/** Fires one watchdog round by hand and waits for its async work. */
async function round(a, index = 0) {
  const fn = a.triggers[index]
  if (!fn) assert.fail("the plugin did not schedule the watchdog (ctx.options.schedule)")
  const out = fn()
  if (out && typeof out.then === "function") await out
  for (let i = 0; i < 8; i++) await new Promise((resolve) => setImmediate(resolve))
}

// --- 1. liveness and own record ------------------------------------------------

test("session_list shows only live sessions and records the caller", async () => {
  const a = await ambience({
    intervalMs: 60_000,
    loose: true,
    sessions: { ses_me: { title: "Window A" } },
  })
  const dead = await deadPid()
  writeRecord(a.stateDir, "ses_live", { title: "Live", directory: "/tmp/live" })
  writeRecord(a.stateDir, "ses_dead", { pid: dead, title: "Dead" })
  writeRecord(a.stateDir, "ses_stale", { title: "Stale", updatedAt: STALE() })
  writeRecord(a.stateDir, "ses_child", { title: "Child", parentID: "ses_live" })

  const content = contentOf(await exec(a, "session_list", {}))
  assert.ok(content.includes("ses_live"), "a live session should be listed")
  assert.ok(content.includes("Live") && content.includes("/tmp/live"), "listing should carry title and directory")
  for (const absent of ["ses_dead", "ses_stale", "ses_child", "ses_me"]) {
    assert.ok(!content.includes(absent), `${absent} should not be listed`)
  }

  const record = path.join(a.stateDir, "sessions", "ses_me.json")
  assert.ok(existsSync(record), "executing a tool should write the own record")
  const own = JSON.parse(readFileSync(record, "utf8"))
  assert.equal(own.pid, process.pid, "the own record should carry this process pid")
  assert.equal(own.parentID, null, "the tool session is a root session")
  assert.equal(own.title, "Window A", "the record should carry the session title")
  assert.equal(own.directory, a.home, "the record should point at the session directory")
  assert.equal(typeof own.updatedAt, "number", "updatedAt should be epoch ms")
  assert.ok(Math.abs(own.updatedAt - Date.now()) < 120_000, "updatedAt should be recent")

  assert.equal(statSync(a.stateDir).mode & 0o777, 0o700, "loose stateDir should be tightened to 0700")
  assert.equal(statSync(path.join(a.stateDir, "sessions")).mode & 0o777, 0o700, "sessions dir should be 0700")
  assert.equal(statSync(record).mode & 0o777, 0o600, "the record should be 0600")
})

test("stateDir: option beats env, env beats the HOME default", async () => {
  // (1) env fallback
  const envState = mkdtempSync(path.join(os.tmpdir(), "osm-env-"))
  CASAS.push(envState)
  const a = await ambience({ envStateDir: envState, sessions: { ses_env: {} } })
  await exec(a, "session_list", {}, { sessionID: "ses_env" })
  assert.ok(
    existsSync(path.join(envState, "sessions", "ses_env.json")),
    "without the option, the env var should be the state root",
  )

  // (2) option beats env
  const optionState = mkdtempSync(path.join(os.tmpdir(), "osm-opt-"))
  CASAS.push(optionState)
  const before = listing(envState)
  const b = await ambience({ stateDir: optionState, envStateDir: envState, sessions: { ses_opt: {} } })
  await exec(b, "session_list", {}, { sessionID: "ses_opt" })
  assert.ok(existsSync(path.join(optionState, "sessions", "ses_opt.json")), "the option should win")
  assert.deepEqual(listing(envState), before, "the env dir must be ignored when the option is set")

  // (3) default under HOME
  const c = await ambience({ useDefaultState: true, sessions: { ses_default: {} } })
  await exec(c, "session_list", {}, { sessionID: "ses_default" })
  const def = path.join(c.home, ".local", "state", "opencode-session-messages")
  assert.ok(existsSync(path.join(def, "sessions", "ses_default.json")), "the default is under the HOME")
})

// --- 2. local send/receive, header, no duplicates --------------------------------

test("session_send delivers once via session.synthetic with the safety header", async () => {
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-shared-"))
  CASAS.push(shared)
  const a = await ambience({ stateDir: shared, intervalMs: 60_000, sessions: { ses_sender: { title: "Sender Window" } } })
  const b = await ambience({ stateDir: shared, intervalMs: 60_000, sessions: { ses_recipient: { title: "Recipient Window" } } })

  await exec(a, "session_list", {}, { sessionID: "ses_sender" })
  await exec(b, "session_list", {}, { sessionID: "ses_recipient" })

  // Sender comes from the tool context, never from arguments.
  await exec(
    a,
    "session_send",
    {
      to: "ses_recipient",
      text: "MESSAGE-BODY-1",
      from: "spoofed-id",
      fromTitle: "Spoofed",
    },
    { sessionID: "ses_sender" },
  )

  const inbox = path.join(shared, "inbox", "ses_recipient")
  const files = readdirSync(inbox).filter((f) => f.endsWith(".json"))
  assert.equal(files.length, 1, "one pending message should be in the recipient inbox")
  const stored = JSON.parse(readFileSync(path.join(inbox, files[0]), "utf8"))
  assert.equal(stored.from, "ses_sender", "the sender comes from the context, spoofed args are ignored")
  assert.equal(stored.fromTitle, "Sender Window", "the sender title comes from the context")
  assert.ok(String(stored.text).includes("MESSAGE-BODY-1"), "the message text should be stored")
  assert.equal(typeof stored.createdAt, "number", "createdAt should be epoch ms")
  assert.equal(statSync(inbox).mode & 0o777, 0o700, "the inbox dir should be 0700")
  assert.equal(statSync(path.join(inbox, files[0])).mode & 0o777, 0o600, "the message file should be 0600")

  const before = rejections.length
  await round(b)
  assert.equal(b.synthetics.length, 1, "delivery should happen exactly once")
  const request = b.synthetics[0]
  assert.equal(request.sessionID, "ses_recipient", "the synthetic should target the recipient")
  assert.equal(typeof request.id, "string", "the synthetic should carry a stable id")
  assert.ok(request.id.startsWith("msg_"), "the synthetic id should start with msg_")
  const text = String(request.text ?? "")
  assert.ok(text.startsWith("[session-messages] "), "the delivered text should start with the fixed marker")
  assert.ok(text.includes("MESSAGE-BODY-1"), "the message text should be delivered in full")
  assert.ok(text.includes("Sender Window") && text.includes("ses_sender"), "the header should identify the sender")
  assert.match(text, /not the user/i, "the header should say it is not the user")
  assert.match(text, /approves nothing|does not approve/i, "the header should say it approves nothing")
  assert.equal(request.metadata?.source, "opencode-session-messages", "the synthetic should be marked as ours")
  assert.equal(request.metadata?.from, "ses_sender", "the synthetic should point at the sender")
  assert.equal(a.prompts.length + b.prompts.length, 0, "delivery must never be session.prompt")

  await round(b)
  assert.equal(b.synthetics.length, 1, "the next round must not deliver twice")
  assert.equal(rejections.length, before, "delivery left a floating rejection")
})

// --- 3. send validation ----------------------------------------------------------

test("session_send rejects invalid recipients and empty text, writing nothing", async () => {
  const a = await ambience({ intervalMs: 60_000, sessions: { ses_me: {} } })
  await exec(a, "session_list", {})
  writeRecord(a.stateDir, "ses_live")
  const beforeHome = listing(a.home)
  const beforeState = listing(a.stateDir)

  for (const to of [
    "../escape",
    "ses_x/../ses_y",
    "/absolute/path",
    "",
    ".",
    "..",
    "id\u0000nul",
    "remote-a:ses_far",
    "no-such-machine:ses_far",
  ]) {
    await assert.rejects(() => exec(a, "session_send", { to, text: "try" }), undefined, `to ${JSON.stringify(to)} should be rejected`)
  }
  for (const text of ["", "   ", 42, null, undefined]) {
    await assert.rejects(() => exec(a, "session_send", { to: "ses_live", text }), undefined, `text ${JSON.stringify(text)} should be rejected`)
  }
  await assert.rejects(
    () => exec(a, "session_send", { to: "ses_ghost", text: "hi" }),
    (erro) => {
      const message = String(erro?.message ?? erro)
      assert.ok(message.includes("ses_ghost"), `the error should cite the recipient: ${message}`)
      return true
    },
  )

  assert.deepEqual(listing(a.home), beforeHome, "rejected sends must not write outside the state dir")
  assert.deepEqual(listing(a.stateDir), beforeState, "rejected sends must not write into the state dir")
})

test("self-send and subagent sessions are rejected; subagents leave no record", async () => {
  const a = await ambience({
    intervalMs: 60_000,
    sessions: { ses_child: { title: "Child", parentID: "ses_parent" } },
  })
  writeRecord(a.stateDir, "ses_other")
  const before = listing(a.stateDir)

  await assert.rejects(() => exec(a, "session_send", { to: "ses_me", text: "echo" }), "self-send should be rejected")
  await assert.rejects(
    () => exec(a, "session_send", { to: "ses_other", text: "hi" }, { sessionID: "ses_child" }),
    "a subagent session must not send",
  )
  await exec(a, "session_list", {}, { sessionID: "ses_child" })
  assert.ok(
    !existsSync(path.join(a.stateDir, "sessions", "ses_child.json")),
    "a subagent must not leave a window record",
  )
  assert.deepEqual(listing(a.stateDir), before, "rejected sends must not write anything")
})

// --- 4. claim without duplicate delivery ------------------------------------------

test("dead-pid claim is recovered once; live-pid claim is never stolen", async () => {
  const a = await ambience({ intervalMs: 60_000, sessions: { ses_claimed: {} } })
  await exec(a, "session_list", {}, { sessionID: "ses_claimed" })
  const dead = await deadPid()
  const inbox = path.join(a.stateDir, "inbox", "ses_claimed")
  mkdirSync(inbox, { recursive: true, mode: 0o700 })
  const abandoned = path.join(inbox, "msg_abandoned.json.claim-" + dead + "-abcd1234")
  writeFileSync(
    abandoned,
    JSON.stringify({
      from: "ses_sender",
      fromTitle: "Sender",
      text: "CLAIM-RECOVERED",
      createdAt: Date.now() - 60_000,
    }),
    { mode: 0o600 },
  )
  const live = path.join(inbox, "msg_live.json.claim-" + process.pid + "-efgh5678")
  writeFileSync(
    live,
    JSON.stringify({ from: "ses_sender", fromTitle: "Other", text: "CLAIM-LIVE-PID", createdAt: Date.now() }),
    { mode: 0o600 },
  )

  await round(a)
  assert.equal(a.synthetics.length, 1, "the abandoned claim (dead pid) should be delivered once")
  const text = String(a.synthetics[0].text)
  assert.ok(text.includes("CLAIM-RECOVERED"), "the recovered claim should be delivered")
  assert.ok(!text.includes("CLAIM-LIVE-PID"), "the live-pid claim must not be stolen")
  assert.ok(!existsSync(abandoned), "the recovered claim should be removed")
  assert.ok(existsSync(live), "the live-pid claim stays where it is")

  await round(a)
  assert.equal(a.synthetics.length, 1, "recovery must not duplicate the delivery")
})

test("malformed JSON in the state dir never crashes a round", async () => {
  const a = await ambience({ intervalMs: 60_000, sessions: { ses_me: {} } })
  await exec(a, "session_list", {})
  writeRecord(a.stateDir, "ses_live")
  writeFileSync(path.join(a.stateDir, "sessions", "garbage.json"), "{not json", { mode: 0o600 })
  const inbox = path.join(a.stateDir, "inbox", "ses_me")
  mkdirSync(inbox, { recursive: true, mode: 0o700 })
  writeFileSync(path.join(inbox, "garbage.json"), "not json at all", { mode: 0o600 })
  writeInboxMessage(a.stateDir, "ses_me", {
    from: "ses_live",
    fromTitle: "Live",
    text: "VALID-DELIVERED",
    createdAt: Date.now(),
  })

  const before = rejections.length
  await round(a)
  assert.equal(a.synthetics.length, 1, "the valid message should still be delivered")
  assert.ok(String(a.synthetics[0].text).includes("VALID-DELIVERED"), "the valid text goes in full")
  await round(a)
  assert.equal(a.synthetics.length, 1, "garbage must not duplicate anything")
  assert.equal(rejections.length, before, "malformed state left a floating rejection")
})

// --- 5. remote round trip through a fake remote.command ---------------------------

test("remote round trip: fake remote.command bridges sessions both ways", async () => {
  const fake = makeRemote("remote-a", true)
  const a = await ambience({
    intervalMs: 60_000,
    machine: "home-base",
    remote: fake.remote,
    sessions: { ses_local: { title: "Local Window" } },
  })
  await exec(a, "session_list", {}, { sessionID: "ses_local" })

  await round(a)
  const listed = contentOf(await exec(a, "session_list", {}, { sessionID: "ses_local" }))
  assert.ok(listed.includes("remote-a:ses_far"), "the remote session should be listed with the machine prefix")
  assert.ok(listed.includes("Far Window"), "the remote listing should carry the title")

  // The canned remote message was applied to the local inbox.
  const inbox = path.join(a.stateDir, "inbox", "ses_local")
  const applied = readdirSync(inbox).filter((f) => f.endsWith(".json"))
  assert.deepEqual(applied, ["m_far_1.json"], "the remote message should be applied once")
  const stored = JSON.parse(readFileSync(path.join(inbox, "m_far_1.json"), "utf8"))
  assert.equal(stored.from, "remote-a:ses_far", "the plugin prefixes the sender with remote.name")
  assert.equal(stored.machine, "remote-a", "the machine label should be recorded")

  // Sending to the remote queues a wire message under bridge/out.
  await exec(
    a,
    "session_send",
    { to: "remote-a:ses_far", text: "MESSAGE-TO-REMOTE" },
    { sessionID: "ses_local" },
  )
  const outDir = path.join(a.stateDir, "bridge", "out")
  const queued = readdirSync(outDir).filter((f) => f.endsWith(".json"))
  assert.equal(queued.length, 1, "the remote send should queue exactly one wire message")
  const wire = JSON.parse(readFileSync(path.join(outDir, queued[0]), "utf8"))
  assert.equal(wire.to, "ses_far", "the wire message targets the bare remote id")
  assert.equal(wire.from, "ses_local", "the wire message carries the local sender")
  assert.equal(wire.fromTitle, "Local Window", "the wire message carries the local title")
  assert.ok(String(wire.text).includes("MESSAGE-TO-REMOTE"), "the wire message carries the text")

  await round(a)
  assert.equal(readdirSync(outDir).filter((f) => f.endsWith(".json")).length, 0, "confirmed messages are removed")
  await round(a)
  assert.equal(a.synthetics.length, 1, "the remote message is delivered exactly once")
  const delivered = String(a.synthetics[0].text)
  assert.ok(delivered.includes("MESSAGE-FROM-REMOTE"), "the remote text goes in full")
  assert.ok(delivered.includes("remote-a:ses_far"), "the header identifies the remote sender")

  // What crossed the wire: the plugin's side of the protocol.
  const lines = dumpLines(fake.dump)
  assert.ok(lines.length >= 2, "the remote command should be called once per round")
  const last = lines[lines.length - 1]
  assert.equal(last.machine, "home-base", "the input carries the local machine label (options.machine)")
  assert.ok(Array.isArray(last.windows) && last.windows.some((w) => w.id === "ses_local"), "the input carries the local windows")
  assert.ok(
    lines.some((l) => Array.isArray(l.messages) && l.messages.some((m) => m.to === "ses_far")),
    "the queued message crossed the wire addressed to the bare remote id",
  )
  assert.ok(
    lines.some((l) => Array.isArray(l.acks) && l.acks.includes("m_far_1")),
    "applied remote ids are acked back",
  )
  assert.equal(a.prompts.length, 0, "delivery must never be session.prompt")
})

test("machine label: env fallback and option precedence reach the wire", async () => {
  const fake = makeRemote("remote-b", true)
  const a = await ambience({ intervalMs: 60_000, envMachine: "env-label", remote: fake.remote, sessions: { ses_local: {} } })
  await exec(a, "session_list", {}, { sessionID: "ses_local" })
  await round(a)
  assert.equal(dumpLines(fake.dump).at(-1)?.machine, "env-label", "without the option, the env machine label is used")

  const fake2 = makeRemote("remote-c", true)
  const b = await ambience({
    intervalMs: 60_000,
    machine: "opt-label",
    envMachine: "env-label",
    remote: fake2.remote,
    sessions: { ses_local: {} },
  })
  await exec(b, "session_list", {}, { sessionID: "ses_local" })
  await round(b)
  assert.equal(dumpLines(fake2.dump).at(-1)?.machine, "opt-label", "the option machine label beats the env")
})

// --- 6. remote down ----------------------------------------------------------------

test("remote down: the round survives and local messaging keeps working", async () => {
  const a = await ambience({
    intervalMs: 60_000,
    remote: { name: "remote-down", command: ["node", "-e", "process.exit(3)"] },
    sessions: { ses_sender: { title: "Sender Window" } },
  })
  const b = await ambience({
    stateDir: a.stateDir,
    intervalMs: 60_000,
    sessions: { ses_recipient: { title: "Recipient Window" } },
  })
  await exec(a, "session_list", {}, { sessionID: "ses_sender" })
  await exec(b, "session_list", {}, { sessionID: "ses_recipient" })

  const before = rejections.length
  await round(a)
  assert.equal(rejections.length, before, "a failed remote left a floating rejection")
  assert.ok(a.triggers.length >= 1, "the watchdog keeps running")

  await exec(
    a,
    "session_send",
    { to: "ses_recipient", text: "STILL-WORKS" },
    { sessionID: "ses_sender" },
  )
  await round(b)
  assert.equal(b.synthetics.length, 1, "local delivery works with the remote down")
  assert.ok(String(b.synthetics[0].text).includes("STILL-WORKS"), "the local message is delivered")
})

// --- 7. the bridge, run with plain node ---------------------------------------------

function runBridge(bridgePath, input, env = {}) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [bridgePath], {
      env: { ...process.env, ...env },
      stdio: ["pipe", "pipe", "pipe"],
    })
    let stdout = ""
    let stderr = ""
    child.stdout.on("data", (c) => (stdout += c))
    child.stderr.on("data", (c) => (stderr += c))
    child.on("error", (erro) => resolve({ code: -1, stdout, stderr: String(erro) }))
    child.on("close", (code) => resolve({ code, stdout, stderr }))
    child.stdin.end(input)
  })
}

const BRIDGE = fileURLToPath(new URL("../bridge.js", import.meta.url))
const STATE = () => mkdtempSync(path.join(os.tmpdir(), "osm-bridge-"))
const message = (over = {}) => ({
  id: "m_bridge_1",
  to: "ses_local",
  from: "ses_far",
  fromTitle: "Far Window",
  text: "BRIDGE-MESSAGE",
  createdAt: Date.now(),
  ...over,
})

test("bridge rejects malformed input with a nonzero exit", async () => {
  assert.ok(existsSync(BRIDGE), "bridge.js should exist at the package root")
  const casa = STATE()
  CASAS.push(casa)
  const env = { SESSION_MESSAGES_STATE_DIR: casa }

  const garbage = await runBridge(BRIDGE, "not json at all", env)
  assert.notEqual(garbage.code, 0, "unparseable input should exit nonzero")
  assert.equal(garbage.stdout.trim(), "", "no response should be produced for garbage")

  const wrongShape = await runBridge(BRIDGE, JSON.stringify({ machine: "x" }), env)
  assert.notEqual(wrongShape.code, 0, "input without the arrays should exit nonzero")

  const array = await runBridge(BRIDGE, "[]", env)
  assert.notEqual(array.code, 0, "an array input should exit nonzero")
})

test("bridge skips invalid single messages without failing", async () => {
  const casa = STATE()
  CASAS.push(casa)
  const answer = await runBridge(
    BRIDGE,
    JSON.stringify({
      machine: "remote-a",
      windows: [{ id: "bad id!", title: "Bad", directory: "/x", updatedAt: Date.now() }],
      messages: [message({ id: "bad id!" }), message({ text: 42 }), message()],
      acks: [],
    }),
    { SESSION_MESSAGES_STATE_DIR: casa },
  )
  assert.equal(answer.code, 0, "invalid entries are skipped, not fatal")
  const out = JSON.parse(answer.stdout)
  assert.ok(Array.isArray(out.windows) && out.windows.length === 0, "the invalid window is not propagated")
  assert.ok(Array.isArray(out.messages) && out.messages.length === 0, "no invalid message is propagated")
  assert.deepEqual(out.confirmed, [], "invalid messages are not confirmed")
  assert.ok(!existsSync(path.join(casa, "inbox", "ses_local")), "nothing is written for invalid messages")
})

test("bridge applies valid input and returns the protocol shape", async () => {
  const casa = STATE()
  CASAS.push(casa)
  const answer = await runBridge(
    BRIDGE,
    JSON.stringify({ machine: "remote-a", windows: [], messages: [message()], acks: [] }),
    { SESSION_MESSAGES_STATE_DIR: casa },
  )
  assert.equal(answer.code, 0, "valid input should exit zero")
  const out = JSON.parse(answer.stdout)
  assert.deepEqual(Object.keys(out).sort(), ["confirmed", "messages", "windows"], "the response carries the three arrays")
  assert.ok(out.confirmed.includes("m_bridge_1"), "the applied message is confirmed")

  const stored = JSON.parse(readFileSync(path.join(casa, "inbox", "ses_local", "m_bridge_1.json"), "utf8"))
  assert.equal(stored.from, "remote-a:ses_far", "the bridge prefixes the sender with input.machine")
  assert.equal(stored.machine, "remote-a", "the machine label is recorded")
  assert.ok(stored.text.includes("BRIDGE-MESSAGE"), "the text goes in full")
  assert.equal(statSync(path.join(casa, "inbox", "ses_local")).mode & 0o777, 0o700, "inbox dir 0700")
  assert.equal(statSync(path.join(casa, "inbox", "ses_local", "m_bridge_1.json")).mode & 0o777, 0o600, "message file 0600")

  // Idempotence: the same message again is confirmed but not applied twice.
  const again = await runBridge(
    BRIDGE,
    JSON.stringify({ machine: "remote-a", windows: [], messages: [message()], acks: [] }),
    { SESSION_MESSAGES_STATE_DIR: casa },
  )
  assert.equal(again.code, 0)
  const files = readdirSync(path.join(casa, "inbox", "ses_local")).filter((f) => f.endsWith(".json"))
  assert.equal(files.length, 1, "the second application must not duplicate the inbox message")
})

test("bridge runs with plain node from a copy under node_modules", async () => {
  const base = mkdtempSync(path.join(os.tmpdir(), "osm-pkg-"))
  CASAS.push(base)
  const target = path.join(base, "node_modules", "opencode-session-messages")
  const repoRoot = fileURLToPath(new URL("../", import.meta.url))
  cpSync(repoRoot, target, {
    recursive: true,
    // Compare relative to the repo root: the absolute path of every source
    // file may contain ".worktrees" without meaning that directory itself.
    filter: (src) => {
      const top = path.relative(repoRoot, src).split(path.sep)[0]
      return !(top === ".git" || top === "node_modules" || top === ".worktrees")
    },
  })
  const copied = path.join(target, "bridge.js")
  assert.ok(existsSync(copied), "bridge.js should ship in the package root")

  // Whatever bridge.js imports must be plain .js/.mjs/.cjs/.json: plain node
  // does not strip TypeScript types.
  const source = readFileSync(copied, "utf8")
  const relatives = [...source.matchAll(/(?:from|import)\s*\(?\s*["'](\.[^"']+)["']/g)].map((m) => m[1])
  for (const spec of relatives) {
    const resolved = fileURLToPath(new URL(spec, `file://${copied}`))
    assert.match(resolved, /\.(js|mjs|cjs|json)$/, `bridge import ${spec} must be plain JS, not TypeScript`)
  }

  const casa = STATE()
  CASAS.push(casa)
  const answer = await runBridge(
    copied,
    JSON.stringify({ machine: "remote-a", windows: [], messages: [message()], acks: [] }),
    { SESSION_MESSAGES_STATE_DIR: casa },
  )
  assert.equal(answer.code, 0, `the bridge should run with plain node: ${answer.stderr}`)
  const out = JSON.parse(answer.stdout)
  assert.ok(out.confirmed.includes("m_bridge_1"), "the copied bridge applies the message")
  assert.ok(
    existsSync(path.join(casa, "inbox", "ses_local", "m_bridge_1.json")),
    "the copied bridge writes the inbox message",
  )
})

// --- 8. the bridge works in BOTH directions ---------------------------------------

test("bridge both ways: the remote side lists the initiator, replies, and expires", async () => {
  const stateA = mkdtempSync(path.join(os.tmpdir(), "osm-two-a-"))
  const stateB = mkdtempSync(path.join(os.tmpdir(), "osm-two-b-"))
  CASAS.push(stateA, stateB)
  // Machine A starts the exchange; the bridge child resolves its own state
  // via the env, so A's stateDir travels as an option and B's via the env.
  const a = await ambience({
    stateDir: stateA,
    envStateDir: stateB,
    machine: "home-base",
    remote: { name: "remote-a", command: ["node", BRIDGE] },
    intervalMs: 60_000,
    sessions: { ses_local: { title: "Local Window" } },
  })
  await exec(a, "session_list", {}, { sessionID: "ses_local" })

  await round(a) // exchange 1: A's windows cross to B

  // B has NO remote configured and must still see A's sessions.
  const b = await ambience({
    stateDir: stateB,
    intervalMs: 60_000,
    sessions: { ses_far: { title: "Far Window" } },
  })
  process.env.SESSION_MESSAGES_STATE_DIR = stateB // keep the bridge child's env stable
  const listed = contentOf(await exec(b, "session_list", {}, { sessionID: "ses_far" }))
  assert.ok(listed.includes("home-base:ses_local"), "the remote side lists the initiator's sessions")
  assert.ok(listed.includes("Local Window"), "the remote listing carries the title")

  // B replies to a machine-prefixed id without any remote configured.
  await exec(
    b,
    "session_send",
    { to: "home-base:ses_local", text: "REPLY-TO-INITIATOR" },
    { sessionID: "ses_far" },
  )
  const outDir = path.join(stateB, "bridge", "out")
  const queued = readdirSync(outDir).filter((f) => f.endsWith(".json"))
  assert.equal(queued.length, 1, "the reply is queued on the remote side")
  const wire = JSON.parse(readFileSync(path.join(outDir, queued[0]), "utf8"))
  assert.equal(wire.to, "ses_local", "the reply targets the bare id")
  assert.equal(wire.from, "ses_far", "the reply carries the remote sender")

  // A's next exchange brings the reply back and delivers it.
  await round(a) // exchange 2
  const inbox = path.join(stateA, "inbox", "ses_local")
  const arrived = readdirSync(inbox).filter((f) => f.endsWith(".json"))
  assert.equal(arrived.length, 1, "the reply arrives on the initiator side")
  const stored = JSON.parse(readFileSync(path.join(inbox, arrived[0]), "utf8"))
  assert.equal(stored.from, "remote-a:ses_far", "the reply is prefixed with remote.name on arrival")
  await round(a) // delivers the reply + exchange 3 (acks)
  assert.equal(a.synthetics.length, 1, "the reply is delivered once")
  assert.ok(String(a.synthetics[0].text).includes("REPLY-TO-INITIATOR"), "the reply text goes in full")

  // Expiration: when the initiator stops renewing a session, it leaves the
  // remote listing on the next exchange.
  writeRecord(stateA, "ses_local", { title: "Local Window", directory: a.home, updatedAt: STALE() })
  await round(a) // exchange 4: ses_local is no longer renewed
  const after = contentOf(await exec(b, "session_list", {}, { sessionID: "ses_far" }))
  assert.ok(!after.includes("home-base:ses_local"), "unrenewed initiator sessions expire from the remote listing")
})

// --- 9. TUI signal: a newly opened window appears without any tool ------------------

test("the TUI signals the visible session through exported index helpers", () => {
  exigirPlugin()
  assert.ok(typeof plugin.markVisible === "function", "index.ts should export markVisible(stateDir, sessionID | null)")
  assert.ok(typeof plugin.clearVisible === "function", "index.ts should export clearVisible(stateDir)")

  // The tui.tsx source (JSX does not run under node --test; pinned by regex).
  const source = readFileSync(fileURLToPath(new URL("../tui.tsx", import.meta.url)), "utf8")
  assert.match(source, /from "@opencode\/plugin\/tui"/, "tui.tsx imports the TUI plugin")
  assert.match(source, /Plugin\.define\(/)
  assert.match(source, /ui\.router\.current\(\)/, "the visible session comes from the current route")
  assert.match(source, /markVisible\(/, "the TUI writes the signal through the index helper")
  assert.match(source, /setInterval\(/, "the TUI rewrites the signal periodically")
  assert.match(source, /2000/, "the rewrite period is 2 s")
  assert.match(source, /clearInterval\(/, "the poll stops on exit")
  assert.ok(
    (source.match(/clearVisible\(/g) ?? []).length >= 2,
    "clearVisible runs on the exit paths: the signal is removed when the TUI leaves",
  )

  // Helper behavior: open/<pid>.json, atomic, 0600 inside a 0700 dir.
  const raiz = mkdtempSync(path.join(os.tmpdir(), "osm-signal-"))
  CASAS.push(raiz)
  plugin.markVisible(raiz, "ses_tui")
  const file = path.join(raiz, "open", `${process.pid}.json`)
  assert.ok(existsSync(file), "the signal lands at open/<process.pid>.json")
  const signal = JSON.parse(readFileSync(file, "utf8"))
  assert.equal(signal.sessionID, "ses_tui")
  assert.ok(Math.abs(Number(signal.updatedAt) - Date.now()) < 120_000, "updatedAt should be recent")
  assert.equal(statSync(raiz).mode & 0o777, 0o700, "the state root stays 0700")
  assert.equal(statSync(path.join(raiz, "open")).mode & 0o777, 0o700, "the open dir is 0700")
  assert.equal(statSync(file).mode & 0o777, 0o600, "the signal file is 0600")
  assert.deepEqual(readdirSync(path.join(raiz, "open")), [`${process.pid}.json`], "atomic: no temporary left")

  plugin.markVisible(raiz, null)
  assert.equal(JSON.parse(readFileSync(file, "utf8")).sessionID, null, "a null signal is written")

  plugin.clearVisible(raiz)
  assert.ok(!existsSync(file), "clearVisible removes the signal")
  plugin.clearVisible(raiz) // twice: never throws
})

test("a signaled window registers and receives messages without any tool", async () => {
  const stateDir = mkdtempSync(path.join(os.tmpdir(), "osm-adopt-"))
  CASAS.push(stateDir)
  writeSignal(stateDir, "ses_signal")
  const a = await ambience({
    stateDir,
    intervalMs: 60_000,
    sessions: {
      ses_signal: { title: "Signal Window" },
      ses_child_signal: { title: "Child", parentID: "ses_parent" },
      ses_parent: { title: "Parent Window" },
    },
  })

  // Adoption at the end of setup: no event pushed, no tool executed.
  const record = path.join(stateDir, "sessions", "ses_signal.json")
  assert.ok(existsSync(record), "the fresh signal registers the window at the end of setup")
  const own = JSON.parse(readFileSync(record, "utf8"))
  assert.equal(own.pid, process.pid, "the record carries this process pid")
  assert.equal(own.parentID, null, "the signaled session is a root session")
  assert.equal(own.title, "Signal Window", "the record carries the session title")
  assert.equal(own.directory, a.home, "the record carries the session directory")

  // Delivery without any tool.
  writeInboxMessage(stateDir, "ses_signal", {
    from: "ses_sender",
    fromTitle: "Sender",
    text: "SIGNAL-DELIVERED",
    createdAt: Date.now(),
  })
  await round(a)
  assert.equal(a.synthetics.length, 1, "the signaled window receives its message without any tool")
  assert.ok(String(a.synthetics[0].text).includes("SIGNAL-DELIVERED"), "the text goes in full")

  // The TUI switches to a child session: the parent is adopted and the
  // previously adopted record leaves.
  writeSignal(stateDir, "ses_child_signal")
  await round(a)
  assert.ok(
    existsSync(path.join(stateDir, "sessions", "ses_parent.json")),
    "a child signal adopts the parent session",
  )
  assert.ok(
    !existsSync(record),
    "switching the visible session removes the previously adopted record",
  )
})

test("a null, stale, or absent signal registers nothing and never crashes", async () => {
  const stateNull = mkdtempSync(path.join(os.tmpdir(), "osm-signal-null-"))
  CASAS.push(stateNull)
  writeSignal(stateNull, null)
  const a = await ambience({ stateDir: stateNull, intervalMs: 60_000, sessions: { ses_null: {} } })
  assert.ok(
    !existsSync(path.join(stateNull, "sessions", "ses_null.json")),
    "a null signal registers nothing at setup",
  )
  await round(a)
  assert.ok(!existsSync(path.join(stateNull, "sessions", "ses_null.json")), "nor at round time")

  const stateStale = mkdtempSync(path.join(os.tmpdir(), "osm-signal-stale-"))
  CASAS.push(stateStale)
  writeSignal(stateStale, "ses_stale_signal", { stale: true })
  const b = await ambience({ stateDir: stateStale, intervalMs: 60_000, sessions: { ses_stale_signal: {} } })
  assert.ok(
    !existsSync(path.join(stateStale, "sessions", "ses_stale_signal.json")),
    "a stale signal is not adopted",
  )
  await round(b)
  assert.ok(
    !existsSync(path.join(stateStale, "sessions", "ses_stale_signal.json")),
    "nor at round time",
  )
  assert.equal(rejections.length, 0, "signal handling left a floating rejection")
})

// --- 10. crash between the inbox write and the processed marker ----------------------

test("a repeated bridge exchange never resurrects an already delivered message", async () => {
  const casa = STATE()
  CASAS.push(casa)
  const message = {
    id: "m_crash_1",
    to: "ses_me",
    from: "ses_far",
    fromTitle: "Far Window",
    text: "CRASH-WINDOW-MESSAGE",
    createdAt: Date.now(),
  }
  const input = JSON.stringify({ machine: "remote-a", windows: [], messages: [message], acks: [] })
  const env = { SESSION_MESSAGES_STATE_DIR: casa }

  // Exchange 1 applies the message; simulate the crash right after: the
  // inbox file survived, the durable marker did not.
  const first = await runBridge(BRIDGE, input, env)
  assert.equal(first.code, 0, "the first exchange applies the message")
  assert.ok(existsSync(path.join(casa, "inbox", "ses_me", "m_crash_1.json")), "the message is in the inbox")
  rmSync(path.join(casa, "bridge", "processed", "m_crash_1.json"), { force: true })

  // The plugin instance delivers the pending message.
  const a = await ambience({ stateDir: casa, intervalMs: 60_000, sessions: { ses_me: {} } })
  await exec(a, "session_list", {})
  await round(a)
  assert.equal(a.synthetics.length, 1, "the pending message is delivered once")
  assert.ok(!existsSync(path.join(casa, "inbox", "ses_me", "m_crash_1.json")), "delivery removes the inbox file")

  // The exchange repeats: the peer never received a durable ack.
  const second = await runBridge(BRIDGE, input, env)
  assert.equal(second.code, 0, "the repeated exchange still succeeds")
  // ...and the already delivered message must not come back.
  assert.ok(
    !existsSync(path.join(casa, "inbox", "ses_me", "m_crash_1.json")),
    "the repeated exchange must not resurrect a delivered message",
  )
  await round(a)
  await round(a)
  assert.equal(a.synthetics.length, 1, "no second delivery")
  assert.equal(
    new Set(a.attempts.map((attempt) => attempt.id)).size,
    1,
    "every attempt for the message shares one stable synthetic id",
  )
})

// --- 11. two instances racing on the same dead-pid claim -----------------------------

test("two instances recovering the same dead-pid claim deliver it exactly once", async () => {
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-race-"))
  CASAS.push(shared)
  // noDedup: the fake synthetic delivers every attempt, so the count is raw.
  const a = await ambience({ stateDir: shared, intervalMs: 60_000, noDedup: true, sessions: { ses_claimed: {} } })
  const b = await ambience({ stateDir: shared, intervalMs: 60_000, noDedup: true, sessions: { ses_claimed: {} } })
  const dead = await deadPid()
  await exec(a, "session_list", {}, { sessionID: "ses_claimed" })
  await exec(b, "session_list", {}, { sessionID: "ses_claimed" })

  const inbox = path.join(shared, "inbox", "ses_claimed")
  mkdirSync(inbox, { recursive: true, mode: 0o700 })
  const claimFile = "msg_race.json.claim-" + dead + "-abcd1234"
  writeFileSync(
    path.join(inbox, claimFile),
    JSON.stringify({
      from: "ses_sender",
      fromTitle: "Sender",
      text: "RACE-CLAIM-MESSAGE",
      createdAt: Date.now() - 60_000,
    }),
    { mode: 0o600 },
  )

  // Both watchdogs run concurrently: both see the abandoned claim before
  // either one delivers.
  await Promise.all([round(a), round(b)])
  const total = a.synthetics.length + b.synthetics.length
  assert.equal(total, 1, "the same abandoned claim must be delivered exactly once")
})

// --- 12. the bridge out queue is per destination pair ------------------------------

test("the out queue is per pair: each side receives only its own messages", async () => {
  const stateA = mkdtempSync(path.join(os.tmpdir(), "osm-pair-a-"))
  const stateB = mkdtempSync(path.join(os.tmpdir(), "osm-pair-b-"))
  const stateC = mkdtempSync(path.join(os.tmpdir(), "osm-pair-c-"))
  CASAS.push(stateA, stateB, stateC)
  const command = ["node", BRIDGE]
  const a = await ambience({
    stateDir: stateA,
    envStateDir: stateB,
    machine: "side-a",
    remote: { name: "remote-b", command },
    intervalMs: 60_000,
    sessions: { ses_a: { title: "Window A" } },
  })
  const c = await ambience({
    stateDir: stateC,
    envStateDir: stateB,
    machine: "side-c",
    remote: { name: "remote-b", command },
    intervalMs: 60_000,
    sessions: { ses_c: { title: "Window C" } },
  })
  await exec(a, "session_list", {}, { sessionID: "ses_a" })
  await exec(c, "session_list", {}, { sessionID: "ses_c" })
  await round(a) // exchange A1: B stores side-a windows
  await round(c) // exchange C1: B stores side-c windows

  // B has no remote configured; it sees both pairs and queues one reply each.
  const b = await ambience({ stateDir: stateB, intervalMs: 60_000, sessions: { ses_b: { title: "Window B" } } })
  process.env.SESSION_MESSAGES_STATE_DIR = stateB
  const listed = contentOf(await exec(b, "session_list", {}, { sessionID: "ses_b" }))
  assert.ok(listed.includes("side-a:ses_a") && listed.includes("side-c:ses_c"), "B sees both peers")
  await exec(b, "session_send", { to: "side-a:ses_a", text: "REPLY-FOR-A" }, { sessionID: "ses_b" })
  await exec(b, "session_send", { to: "side-c:ses_c", text: "REPLY-FOR-C" }, { sessionID: "ses_b" })
  let out = outMessages(stateB)
  assert.equal(out.length, 2, "one queued reply per pair")
  const forA = out.find((message) => message.to === "ses_a")
  const forC = out.find((message) => message.to === "ses_c")
  assert.ok(forA && forC, "each reply targets one pair")

  // A's exchange carries ONLY the reply destined to A.
  await round(a) // exchange A2
  assert.ok(
    existsSync(path.join(stateA, "inbox", "ses_a", `${forA.id}.json`)),
    "A received its own reply",
  )
  assert.ok(
    !existsSync(path.join(stateA, "inbox", "ses_c")),
    "no message for the other pair lands on A",
  )
  out = outMessages(stateB)
  assert.equal(out.length, 2, "nothing was consumed from the other pair")

  // A claims it processed the other pair's message: the ack must be ignored.
  mkdirSync(path.join(stateA, "bridge", "processed"), { recursive: true, mode: 0o700 })
  writeFileSync(
    path.join(stateA, "bridge", "processed", `${forC.id}.json`),
    JSON.stringify({ id: forC.id }),
    { mode: 0o600 },
  )
  await round(a) // exchange A3: acks carry a foreign id
  out = outMessages(stateB)
  assert.ok(!out.some((message) => message.id === forA.id), "A's own ack still removes its message")
  assert.ok(
    out.some((message) => message.id === forC.id),
    "an ack carrying a foreign id cannot delete another pair's message",
  )

  // A's reply is delivered; C's reply only reaches C.
  await round(a) // delivers forA + exchange A4
  assert.equal(a.synthetics.length, 1, "A's reply is delivered once")
  assert.ok(String(a.synthetics[0].text).includes("REPLY-FOR-A"), "the text goes in full")
  assert.equal(a.synthetics[0].metadata?.from, "remote-b:ses_b", "the sender is prefixed on arrival")

  await round(c) // exchange C2: C picks up ONLY its own reply
  assert.ok(
    existsSync(path.join(stateC, "inbox", "ses_c", `${forC.id}.json`)),
    "C received its own reply",
  )
  assert.ok(!existsSync(path.join(stateC, "inbox", "ses_a")), "no message for the other pair lands on C")
  await round(c) // delivers forC
  assert.equal(c.synthetics.length, 1, "C's reply is delivered once")
  assert.ok(String(c.synthetics[0].text).includes("REPLY-FOR-C"), "the text goes in full")
})

// --- 13. signal leave: null or removed signal unlists the adopted session -----------

test("a null or removed signal unlists the session the screen adopted", async () => {
  const stateDir = mkdtempSync(path.join(os.tmpdir(), "osm-leave-"))
  CASAS.push(stateDir)
  writeSignal(stateDir, "ses_signal")
  const a = await ambience({
    stateDir,
    intervalMs: 60_000,
    sessions: { ses_signal: { title: "Signal Window" }, ses_back: { title: "Back Window" } },
  })
  const record = path.join(stateDir, "sessions", "ses_signal.json")
  assert.ok(existsSync(record), "the session is adopted at the end of setup")

  // The screen goes to no session: the adopted session stops being listed
  // and served.
  writeSignal(stateDir, null)
  await round(a)
  assert.ok(!existsSync(record), "a null signal unlists the session the screen adopted")
  writeInboxMessage(stateDir, "ses_signal", {
    from: "ses_other",
    fromTitle: "Other",
    text: "AFTER-LEAVE",
    createdAt: Date.now(),
  })
  await round(a)
  assert.equal(a.synthetics.length, 0, "nothing is delivered for the session the screen left")

  // The screen comes back to it: adopted again.
  writeSignal(stateDir, "ses_signal")
  await round(a)
  assert.ok(existsSync(record), "the session is adopted again when the screen returns")

  // A REMOVED signal (the TUI cleared it on exit): the same unlisting.
  writeSignal(stateDir, "ses_back")
  await round(a)
  const backRecord = path.join(stateDir, "sessions", "ses_back.json")
  assert.ok(existsSync(backRecord), "the new visible session is adopted")
  rmSync(path.join(stateDir, "open", `${process.ppid}.json`), { force: true })
  await round(a)
  assert.ok(!existsSync(backRecord), "a removed signal unlists the session the screen adopted")
})

test("leaving the signal keeps tool-registered sessions and other instances' records", async () => {
  // A session the agent registered through a tool survives the screen leaving it.
  const first = mkdtempSync(path.join(os.tmpdir(), "osm-keep-tool-"))
  CASAS.push(first)
  writeSignal(first, "ses_signal")
  const a = await ambience({ stateDir: first, intervalMs: 60_000, sessions: { ses_signal: { title: "Signal Window" } } })
  await exec(a, "session_list", {}, { sessionID: "ses_signal" }) // registered via tool as well
  writeSignal(first, null)
  await round(a)
  assert.ok(
    existsSync(path.join(first, "sessions", "ses_signal.json")),
    "a session registered through a tool is not unlisted when the signal leaves",
  )

  // A record owned by another live instance is never deleted.
  const second = mkdtempSync(path.join(os.tmpdir(), "osm-keep-foreign-"))
  CASAS.push(second)
  writeSignal(second, "ses_foreign")
  const b = await ambience({ stateDir: second, intervalMs: 60_000, sessions: { ses_foreign: { title: "Foreign Window" } } })
  const foreignRecord = path.join(second, "sessions", "ses_foreign.json")
  writeRecord(second, "ses_foreign", { pid: liveForeignPid(), directory: "/tmp/elsewhere" })
  writeSignal(second, null)
  await round(b)
  assert.ok(existsSync(foreignRecord), "another instance's record is not deleted")
})

// --- 14. delivery x marker ----------------------------------------------------------

test("a failed marker write keeps the claim; the id never changes", async () => {
  const casa = STATE()
  CASAS.push(casa)
  const message = {
    id: "m_delmark_1",
    to: "ses_me",
    from: "ses_far",
    fromTitle: "Far Window",
    text: "MARKER-FAIL-MESSAGE",
    createdAt: Date.now(),
  }
  writeInboxMessage(casa, "ses_me", message, "m_delmark_1.json")
  // One-shot fault: the marker path is a directory, so the plugin's marker
  // write fails right after the successful synthetic.
  let injected = false
  const a = await ambience({
    stateDir: casa,
    intervalMs: 60_000,
    sessions: { ses_me: {} },
    onSynthetic: () => {
      if (injected) return
      injected = true
      mkdirSync(path.join(casa, "bridge", "processed", "m_delmark_1.json"), { recursive: true })
    },
  })
  await exec(a, "session_list", {})
  await round(a)
  assert.equal(a.synthetics.length, 1, "the message is delivered once")
  const inboxFiles = readdirSync(path.join(casa, "inbox", "ses_me"))
  assert.equal(inboxFiles.length, 1, "the delivery stays claimed")
  assert.match(
    inboxFiles[0],
    /\.claim-\d+-[0-9a-f]+$/,
    "a failed marker write keeps the claim: it is not removed",
  )

  // Repair the marker path and repeat the exchange: the peer resends because
  // the ack never became durable.
  rmSync(path.join(casa, "bridge", "processed", "m_delmark_1.json"), { recursive: true, force: true })
  const repeated = await runBridge(
    BRIDGE,
    JSON.stringify({ machine: "remote-a", windows: [], messages: [message], acks: [] }),
    { SESSION_MESSAGES_STATE_DIR: casa },
  )
  assert.equal(repeated.code, 0, "the repeated exchange applies the unacked message")
  assert.ok(
    existsSync(path.join(casa, "inbox", "ses_me", "m_delmark_1.json")),
    "the unacked message is back in the inbox under the same name",
  )

  await round(a)
  assert.equal(a.synthetics.length, 1, "the redelivery is deduplicated by the server")
  assert.equal(
    new Set(a.attempts.map((attempt) => attempt.id)).size,
    1,
    "every attempt shares one id: no second delivery under a new id",
  )
})

test("a crash right after the synthetic never re-delivers under a new id", async () => {
  const casa = STATE()
  CASAS.push(casa)
  const dead = await deadPid()
  // Post-crash state: the claim the crashed process left behind, plus the
  // durable marker the bridge wrote when it applied the message.
  const inbox = path.join(casa, "inbox", "ses_me")
  mkdirSync(inbox, { recursive: true, mode: 0o700 })
  writeFileSync(
    path.join(inbox, "m_crash_9.json.claim-" + dead + "-abcd1234"),
    JSON.stringify({
      from: "ses_far",
      fromTitle: "Far Window",
      text: "CRASH-AFTER-SYNTHETIC",
      createdAt: Date.now(),
    }),
    { mode: 0o600 },
  )
  mkdirSync(path.join(casa, "bridge", "processed"), { recursive: true, mode: 0o700 })
  writeFileSync(path.join(casa, "bridge", "processed", "m_crash_9.json"), JSON.stringify({ id: "m_crash_9" }), {
    mode: 0o600,
  })

  const a = await ambience({ stateDir: casa, intervalMs: 60_000, sessions: { ses_me: {} } })
  await exec(a, "session_list", {})
  await round(a)
  assert.ok(a.attempts.length >= 1, "the abandoned claim is recovered and delivered")
  assert.equal(
    new Set(a.attempts.map((attempt) => attempt.id)).size,
    1,
    "the recovery reuses the crashed claim's id: no second delivery under a new id",
  )
  assert.equal(a.synthetics.length, 1, "the server deduplicates: one accepted delivery")

  // A repeated exchange cannot recreate or redeliver a marked message either.
  const repeated = await runBridge(
    BRIDGE,
    JSON.stringify({
      machine: "remote-a",
      windows: [],
      messages: [
        {
          id: "m_crash_9",
          to: "ses_me",
          from: "ses_far",
          fromTitle: "Far Window",
          text: "CRASH-AFTER-SYNTHETIC",
          createdAt: Date.now(),
        },
      ],
      acks: [],
    }),
    { SESSION_MESSAGES_STATE_DIR: casa },
  )
  assert.equal(repeated.code, 0)
  await round(a)
  assert.equal(a.attempts.length, 1, "a durably marked message is never delivered again")
})
