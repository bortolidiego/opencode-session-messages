// RED tests for docs/specs/robustez.md ("Criteria of done", items 1 to 5).
// The 0.2 behaviours do not exist yet: every behavioural test below FAILS today
// and turns green as the spec is implemented. Nothing here touches network,
// SSH, Docker or a running OpenCode: temporary dirs only, a stub for
// @opencode/plugin, and child processes limited to `sleep` and plain `node`
// scripts (including the package's own bridge.js).
//
// Reference (read only, named in the spec): the private profile's plugin and
// its checks. The behaviours are ported; the private names are not.
//
// FIXED PUBLIC INTERFACE added on top of test/plugin.test.mjs (the
// implementation must keep everything already fixed there):
// - ctx.options.argv: string[] (default process.argv). The process is a
//   SERVER when argv contains "serve". Inside a server, the plugin state (the
//   sessions this process serves and the watchdog takeover) survives plugin
//   re-setups in the living process; outside a server every setup is an
//   isolated instance. The tests reset unknown globalThis keys between tests
//   and use a fresh state root per test, so any equivalent mechanism passes.
// - Service mode (argv contains "--service"): one process hosts many
//   sessions. Every ROOT session SEEN is announced and served. Sources: the
//   events session.created, session.execution.started and
//   session.inbox.enqueued, plus the tool call itself. ctx.session.list is
//   NEVER a source. A subagent (parentID set) is never announced. In service
//   mode a session without any activity for 12h leaves the listing (renewing
//   the record is not activity; events and tool use are). A fresh record
//   owned by another live pid is neither overwritten nor served by this
//   process; a stale one is taken over. Without "--service" the standalone
//   behaviour stays: one session per process.
// - ctx.event.subscribe({ types, signal }): the plugin subscribes at least to
//   session.created, session.deleted, session.execution.started,
//   session.inbox.enqueued and location.shutdown.
// - location.shutdown for the plugin's OWN directory followed by that setup's
//   cleanup is an eviction: the watchdog keeps running (the window stays
//   listed and served) until a later setup takes it over. A cleanup without
//   that event, or a shutdown of ANOTHER directory, stops the watchdog as
//   before. A new setup replaces the previous watchdog: exactly one active
//   timer afterwards; the replaced setup's late dispose does not stop the new
//   one; the new setup inherits the sessions learned before.
// - Bridge lock: <stateDir>/bridge/lock.json = JSON with a numeric `pid`.
//   Only the lock holder runs a bridge round. A lock whose pid is alive (and
//   foreign) skips the round and is preserved byte for byte; a lock whose pid
//   is dead is recovered: the round runs and the lock is rewritten with the
//   new owner. The lock survives between rounds and is removed on dispose.
// - ctx.options.remoteTimeoutMs: number > 0 (default 10000): the remote
//   command call gives up at the deadline and the child is killed; the queue
//   stays for the next round. bridge.js gives up ON ITS OWN when stdin never
//   ends: env SESSION_MESSAGES_BRIDGE_TIMEOUT_MS (positive ms, default 8000),
//   nonzero exit, empty stdout.
// - ctx.options.remote may also come from the env SESSION_MESSAGES_REMOTE
//   (JSON { name, command: string[] }): the option wins; unparsable or
//   wrongly shaped JSON means local only, never a crash.
//
// FIXED PUBLIC INTERFACE pinned by the review of ac4c9d2 (the "(revisao)"
// tests):
// - (1) The remote windows a bridge response brings belong to the state root,
//   not to the lock holder's memory: a second instance on the same stateDir
//   lists them (session_list) and sends to them (session_send queues under
//   bridge/out for the lock holder to carry on its next exchange).
// - (2) A dispose or watchdog replacement while a bridge round is in flight
//   must not free the lock: no second exchange may start until the in-flight
//   one finishes or its child is cancelled and awaited. Exactly ONE exchange
//   completes.
// - (3) A second setup that starts while the first is still awaiting
//   ctx.tool.transform leaves exactly ONE timer: the replaced setup's
//   watchdog is never orphaned, and its late dispose leaves nothing behind.
import { registerHooks } from "node:module"
import { spawn } from "node:child_process"
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs"
import os from "node:os"
import path from "node:path"
import { fileURLToPath } from "node:url"
import { after, beforeEach, test } from "node:test"
import assert from "node:assert/strict"

// Captured BEFORE the plugin loads: unknown globalThis keys are the plugin's
// process state; they are wiped between tests for isolation.
const CHAVES_ORIGINAIS = new Set(Reflect.ownKeys(globalThis))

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

// --- plugin under test ---------------------------------------------------------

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
  SESSION_MESSAGES_REMOTE: process.env.SESSION_MESSAGES_REMOTE,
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

// --- per-test state -------------------------------------------------------------

let casa = ""
let raiz = ""
let relogios = []
let assinantes = []
let fichas = new Map()

beforeEach(() => {
  for (const chave of Reflect.ownKeys(globalThis)) {
    if (!CHAVES_ORIGINAIS.has(chave)) Reflect.deleteProperty(globalThis, chave)
  }
  casa = mkdtempSync(path.join(os.tmpdir(), "osm-robust-home-"))
  raiz = mkdtempSync(path.join(os.tmpdir(), "osm-robust-state-"))
  CASAS.push(casa, raiz)
  process.env.HOME = casa
  delete process.env.SESSION_MESSAGES_STATE_DIR
  delete process.env.SESSION_MESSAGES_MACHINE
  delete process.env.SESSION_MESSAGES_REMOTE
  relogios = []
  assinantes = []
  fichas = new Map()
})

const assentar = () => new Promise((resolve) => setTimeout(resolve, 30))

const MIN = 60_000
const HORA = 60 * MIN

/** argv of a single-window server, of the background service, and of anything
 * that is not a server (isolated instances, like separate processes). */
const JANELA = [process.execPath, "/usr/local/bin/opencode", "serve", "--stdio"]
const SERVICO = [process.execPath, "/usr/local/bin/opencode", "serve", "--service"]
const ISOLADO = [process.execPath, "not-a-server"]

// --- fake ctx assembly -----------------------------------------------------------

async function abrir(over = {}) {
  exigirPlugin()
  const diretorio = path.join(casa, over.pasta ?? "projeto")
  const stateDir = over.stateDir ?? raiz

  const definicoes = new Map()
  const gatilhos = []
  const synthetics = []
  const attempts = []
  const prompts = []
  const seenIds = new Set()

  const fichaDe = (sessionID) => ({
    id: sessionID,
    title: `Window ${sessionID}`,
    parentID: null,
    location: { directory: diretorio },
    ...fichas.get(sessionID),
  })

  const ctx = {
    location: { directory: diretorio },
    options: {
      ...(stateDir !== undefined ? { stateDir } : {}),
      ...(over.machine !== undefined ? { machine: over.machine } : {}),
      ...(over.remote !== undefined ? { remote: over.remote } : {}),
      ...(over.remoteTimeoutMs !== undefined ? { remoteTimeoutMs: over.remoteTimeoutMs } : {}),
      ...(over.argv !== undefined ? { argv: over.argv } : {}),
      ...(over.intervalMs !== undefined ? { intervalMs: over.intervalMs } : {}),
      schedule: (fn, ms) => {
        const timer = { fn, cancelled: false }
        relogios.push(timer)
        gatilhos.push(timer)
        return () => {
          timer.cancelled = true
        }
      },
    },
    event: {
      // Like the server: only the subscribed types arrive; abort ends the flow.
      subscribe: async (opcoes = {}) => {
        const fila = []
        let esperando
        let fechado = false
        assinantes.push((evento) => {
          if (fechado || (opcoes.types && !opcoes.types.includes(evento.type))) return
          if (esperando) {
            esperando({ value: evento, done: false })
            esperando = undefined
          } else {
            fila.push(evento)
          }
        })
        opcoes.signal?.addEventListener("abort", () => {
          fechado = true
          esperando?.({ value: undefined, done: true })
        })
        return {
          [Symbol.asyncIterator]: () => ({
            next: () =>
              new Promise((resolve) => {
                if (fila.length) resolve({ value: fila.shift(), done: false })
                else if (fechado) resolve({ value: undefined, done: true })
                else esperando = resolve
              }),
          }),
        }
      },
    },
    tool: {
      transform: async (cb) => {
        cb({ add: (definition) => definicoes.set(String(definition?.name), definition) })
        // Overlapping setups: the second setup may start while the first is
        // still inside ctx.tool.transform.
        if (over.transformPendente) await over.transformPendente
        return { dispose: async () => {} }
      },
    },
    session: {
      get: async ({ sessionID }) => {
        const id = String(sessionID)
        return fichaDe(id)
      },
      // The service knows old sessions: none of them may be announced.
      list: async () => [fichaDe("ses_so_na_lista")],
      synthetic: async (request) => {
        attempts.push(request)
        const id = typeof request?.id === "string" ? request.id : undefined
        if (id !== undefined) {
          if (seenIds.has(id)) return { ...request, duplicate: true }
          seenIds.add(id)
        }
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

  const limpeza = await plugin.default.setup(ctx)
  await assentar()

  return {
    diretorio,
    stateDir,
    gatilhos,
    tools: definicoes,
    synthetics,
    attempts,
    prompts,
    dispose: async () => {
      if (typeof limpeza === "function") await limpeza()
      await assentar()
    },
    usar: async (nome, args, sessionID = "ses_me") => {
      const definition = definicoes.get(nome)
      if (!definition || typeof definition.execute !== "function") {
        assert.fail(`the tool ${nome} was not registered by the plugin`)
      }
      const saida = await definition.execute(args, {
        sessionID,
        messageID: "msg_test",
        agent: "build",
        directory: diretorio,
        worktree: diretorio,
        abort: new AbortController().signal,
        signal: new AbortController().signal,
        metadata: () => {},
        ask: async () => {},
      })
      await assentar()
      return saida
    },
  }
}

const contentOf = (answer) => String(answer?.content ?? "")

async function emitir(type, data = {}, directory = path.join(casa, "projeto")) {
  for (const assinante of assinantes) {
    assinante({
      id: `evt_${Math.random().toString(36).slice(2)}`,
      type,
      location: { directory },
      data,
    })
  }
  await assentar()
}

/** The location is evicted: the event of the directory comes, then the cleanup. */
async function evictar(s) {
  await emitir("location.shutdown", {}, s.diretorio)
  await s.dispose()
}

/** Active timers across every setup of the current test ("process"). */
const ativos = () => relogios.filter((timer) => !timer.cancelled)

/** Fires every active watchdog of the process by hand, one after another. */
async function volta() {
  for (const timer of ativos()) await timer.fn()
  await assentar()
}

/** Fires ONE instance's watchdog round by hand and waits for its async work. */
async function round(a, index = 0) {
  const timer = a.gatilhos[index]
  if (!timer) assert.fail("the plugin did not schedule the watchdog (ctx.options.schedule)")
  const out = timer.fn()
  if (out && typeof out.then === "function") await out
  for (let i = 0; i < 8; i++) await new Promise((resolve) => setImmediate(resolve))
}

/** Mock clock (like the original checks): moves Date.now for the whole test. */
function avancarRelogio(t) {
  const real = Date.now.bind(Date)
  let desvio = 0
  t.mock.method(Date, "now", () => real() + desvio)
  return (ms) => {
    desvio += ms
  }
}

// --- state root readers (the per-test default root) ------------------------------

const arquivoDaJanela = (id) => path.join(raiz, "sessions", `${id}.json`)

const registro = (id) => {
  try {
    return JSON.parse(readFileSync(arquivoDaJanela(id), "utf8"))
  } catch {
    return undefined
  }
}

const pidVivo = (pid) => {
  const n = Number(pid)
  if (!Number.isInteger(n) || n <= 0) return false
  try {
    process.kill(n, 0)
    return true
  } catch {
    return false
  }
}

/** Session records that are alive right now: the windows the process serves. */
const anunciadas = () => {
  let names = []
  try {
    names = readdirSync(path.join(raiz, "sessions"))
  } catch {
    return []
  }
  return names
    .filter((name) => name.endsWith(".json"))
    .map((name) => name.slice(0, -".json".length))
    .filter((id) => {
      const record = registro(id)
      return record && pidVivo(record.pid) && Date.now() - Number(record.updatedAt) < 2 * MIN
    })
    .sort()
}

let messageCounter = 0

/** A pending message for one session, as a sender would have written it. */
function deixarMensagem(para, texto) {
  const inbox = path.join(raiz, "inbox", para)
  mkdirSync(inbox, { recursive: true, mode: 0o700 })
  writeFileSync(
    path.join(inbox, `m_${++messageCounter}.json`),
    JSON.stringify({ from: "ses_outra", fromTitle: "Outra", text: texto, createdAt: Date.now() }),
    { mode: 0o600 },
  )
}

/** Who received a given text (one position per delivery). */
const entregas = (s, texto) =>
  s.synthetics.filter((item) => String(item.text).includes(texto)).map((item) => item.sessionID)

// --- part 2 helpers: child processes, wire queue, fake remote ---------------------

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

function writeOutMessage(stateDir, message) {
  const out = path.join(stateDir, "bridge", "out")
  mkdirSync(out, { recursive: true, mode: 0o700 })
  writeFileSync(path.join(out, `${message.id}.json`), JSON.stringify(message), { mode: 0o600 })
}

function outMessages(stateDir) {
  let entries = []
  try {
    entries = readdirSync(path.join(stateDir, "bridge", "out"))
  } catch {
    return []
  }
  const found = []
  for (const entry of entries) {
    if (!entry.endsWith(".json")) continue
    try {
      const message = JSON.parse(readFileSync(path.join(stateDir, "bridge", "out", entry), "utf8"))
      if (message && typeof message.id === "string") found.push(message)
    } catch {
      /* unreadable entry ignored */
    }
  }
  return found
}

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
      messages: [],
      confirmed: (Array.isArray(input.messages) ? input.messages : []).map((m) => m.id),
    };
    process.stdout.write(JSON.stringify(out));
  } catch {
    process.exit(1);
  }
});
`

function makeRemote(name) {
  const home = mkdtempSync(path.join(os.tmpdir(), "osm-remote-"))
  CASAS.push(home)
  const script = path.join(home, "fake-bridge.mjs")
  writeFileSync(script, FAKE_REMOTE)
  const dump = path.join(home, "fake-inputs.jsonl")
  return { remote: { name, command: ["node", script, dump] }, dump, home }
}

/** Lines of a fake-remote input dump, oldest first. */
const dumpLines = (dump) => {
  try {
    return readFileSync(dump, "utf8")
      .trim()
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line))
  } catch {
    return []
  }
}

function runBridge(bridgePath, input, env = {}) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [bridgePath], {
      env: { ...process.env, ...env },
      stdio: ["pipe", "pipe", "pipe"],
    })
    let stdout = ""
    let stderr = ""
    child.stdout.on("data", (chunk) => (stdout += chunk))
    child.stderr.on("data", (chunk) => (stderr += chunk))
    child.on("error", (erro) => resolve({ code: -1, stdout, stderr: String(erro) }))
    child.on("close", (code) => resolve({ code, stdout, stderr }))
    child.stdin.end(input)
  })
}

const BRIDGE = fileURLToPath(new URL("../bridge.js", import.meta.url))

const lockFile = (stateDir) => path.join(stateDir, "bridge", "lock.json")

// --- 1. service mode: one process, many sessions ---------------------------------

test("(1) service announces and delivers every root session seen by events; session.list is never a source", async () => {
  const s = await abrir({ argv: SERVICO, intervalMs: 60_000 })
  await emitir("session.created", { sessionID: "ses_a", title: "Window ses_a" })
  await emitir("session.execution.started", { sessionID: "ses_b" })
  await emitir("session.inbox.enqueued", { sessionID: "ses_c" })
  // A subagent seen by any source never becomes a window.
  fichas.set("ses_filha", { parentID: "ses_pai" })
  await emitir("session.created", { sessionID: "ses_filha", parentID: "ses_pai", title: "Child" })
  await emitir("session.execution.started", { sessionID: "ses_filha" })

  deixarMensagem("ses_a", "PARA-A")
  deixarMensagem("ses_b", "PARA-B")
  deixarMensagem("ses_c", "PARA-C")
  deixarMensagem("ses_filha", "PARA-FILHA")
  await volta()

  assert.deepEqual(anunciadas(), ["ses_a", "ses_b", "ses_c"], "only the seen root sessions")
  for (const id of ["ses_a", "ses_b", "ses_c"]) {
    const record = registro(id)
    assert.equal(record?.pid, process.pid, `${id} belongs to this process`)
    assert.equal(record?.parentID, null, `${id} is a root session`)
    assert.equal(record?.title, `Window ${id}`, `${id} carries the session title`)
  }
  assert.equal(registro("ses_filha"), undefined, "a subagent is never announced")
  assert.deepEqual(entregas(s, "PARA-A"), ["ses_a"])
  assert.deepEqual(entregas(s, "PARA-B"), ["ses_b"])
  assert.deepEqual(entregas(s, "PARA-C"), ["ses_c"])
  assert.equal(entregas(s, "PARA-FILHA").length, 0, "nothing is delivered to a subagent")
  assert.equal(registro("ses_so_na_lista"), undefined, "session.list is never a source")
  assert.equal(s.prompts.length, 0, "delivery must never be session.prompt")
})

test("(1) service: a session idle for 12h leaves; renewing the record is not activity", async (t) => {
  const avancar = avancarRelogio(t)
  const s = await abrir({ argv: SERVICO, intervalMs: 60_000 })
  await emitir("session.created", { sessionID: "ses_parada", title: "Window ses_parada" })
  await emitir("session.created", { sessionID: "ses_ativa", title: "Window ses_ativa" })

  avancar(11 * HORA)
  await volta()
  await emitir("session.execution.started", { sessionID: "ses_ativa" })
  await volta()
  assert.deepEqual(anunciadas(), ["ses_ativa", "ses_parada"], "with 11h idle both stay")

  avancar(HORA + MIN)
  await volta()
  assert.deepEqual(anunciadas(), ["ses_ativa"], "the one idle for more than 12h leaves")
  deixarMensagem("ses_parada", "TARDE-DEMAIS")
  await volta()
  assert.equal(
    entregas(s, "TARDE-DEMAIS").length,
    0,
    "nothing is delivered to the expired session",
  )
})

test("(1) service: a fresh record from another live pid is neither overwritten nor served; a stale one is taken over", async () => {
  const outro = process.ppid
  mkdirSync(path.join(raiz, "sessions"), { recursive: true, mode: 0o700 })
  const fresco = JSON.stringify({
    pid: outro,
    directory: "/tmp/elsewhere",
    title: "Window ses_dela",
    updatedAt: Date.now() - 30_000,
    parentID: null,
  })
  writeFileSync(arquivoDaJanela("ses_dela"), fresco, { mode: 0o600 })
  writeFileSync(
    arquivoDaJanela("ses_vencida"),
    JSON.stringify({
      pid: outro,
      directory: "/tmp/elsewhere",
      title: "Window ses_vencida",
      updatedAt: Date.now() - 3 * MIN,
      parentID: null,
    }),
    { mode: 0o600 },
  )

  const s = await abrir({ argv: SERVICO, intervalMs: 60_000 })
  await emitir("session.created", { sessionID: "ses_minha", title: "Window ses_minha" })
  await emitir("session.created", { sessionID: "ses_dela", title: "Window ses_dela" })
  await emitir("session.created", { sessionID: "ses_vencida", title: "Window ses_vencida" })
  deixarMensagem("ses_dela", "E-DA-OUTRA")
  await volta()

  assert.equal(
    readFileSync(arquivoDaJanela("ses_dela"), "utf8"),
    fresco,
    "a fresh foreign record is untouched",
  )
  assert.equal(
    entregas(s, "E-DA-OUTRA").length,
    0,
    "the owner of the record is the one who delivers",
  )
  assert.equal(registro("ses_minha")?.pid, process.pid)
  assert.equal(registro("ses_vencida")?.pid, process.pid, "a stale record is taken over")
})

test("(1) guard: without --service it is still one session per process, even across setups", async () => {
  const a = await abrir({ argv: JANELA, intervalMs: 60_000, pasta: "um" })
  await emitir("session.created", { sessionID: "ses_a", title: "Window ses_a" })
  await emitir("session.created", { sessionID: "ses_b", title: "Window ses_b" })
  await emitir("session.execution.started", { sessionID: "ses_b" })
  await a.usar("session_list", {}, "ses_b")
  await volta()
  assert.deepEqual(anunciadas(), ["ses_a"], "the first session of the process is the window")

  await evictar(a)
  const b = await abrir({ argv: JANELA, intervalMs: 60_000, pasta: "dois" })
  await emitir("session.created", { sessionID: "ses_c", title: "Window ses_c" })
  await b.usar("session_list", {}, "ses_c")
  await volta()
  assert.deepEqual(anunciadas(), ["ses_a"], "a later session never takes over the process window")
})

// --- 2. eviction and re-setup inside a living process -----------------------------

test("(2) after a location shutdown of its own directory plus the cleanup, the window keeps renewing and delivering, once", async (t) => {
  const avancar = avancarRelogio(t)
  const s = await abrir({ argv: JANELA })
  await s.usar("session_list", {}, "ses_a")
  await evictar(s)

  avancar(3 * MIN)
  deixarMensagem("ses_a", "POS-EVICCAO")
  await volta()
  assert.deepEqual(anunciadas(), ["ses_a"], "the record stays fresh after the eviction")
  assert.deepEqual(entregas(s, "POS-EVICCAO"), ["ses_a"])
  await volta()
  assert.equal(entregas(s, "POS-EVICCAO").length, 1, "no repeated delivery")
})

test("(2) a new setup after the eviction replaces the timer and inherits the session", async (t) => {
  const avancar = avancarRelogio(t)
  const a = await abrir({ argv: JANELA, pasta: "um" })
  await a.usar("session_list", {}, "ses_a")
  await evictar(a)
  const b = await abrir({ argv: JANELA, pasta: "dois" })

  assert.equal(ativos().length, 1, "one timer only in the process")
  avancar(3 * MIN)
  deixarMensagem("ses_a", "HERDADA")
  await volta()
  assert.deepEqual(anunciadas(), ["ses_a"], "the inherited session stays listed")
  assert.deepEqual(entregas(b, "HERDADA"), ["ses_a"], "the new setup serves the inherited session")
})

test("(2) a new setup without the previous cleanup: one timer; the replaced setup's late dispose does not stop the new one", async () => {
  const a = await abrir({ argv: JANELA, pasta: "um" })
  await a.usar("session_list", {}, "ses_a")
  const b = await abrir({ argv: JANELA, pasta: "dois" })
  assert.equal(ativos().length, 1, "the previous timer is replaced")
  await a.dispose()
  assert.equal(ativos().length, 1, "the replaced setup's cleanup does not stop the new timer")
  deixarMensagem("ses_a", "DO-NOVO")
  await volta()
  assert.deepEqual(entregas(b, "DO-NOVO"), ["ses_a"])
})

test("(2) a reload (cleanup without the event) and a new setup inherits the session", async () => {
  const a = await abrir({ argv: JANELA, pasta: "um" })
  await a.usar("session_list", {}, "ses_a")
  await a.dispose()
  const b = await abrir({ argv: JANELA, pasta: "dois" })
  assert.equal(ativos().length, 1)
  deixarMensagem("ses_a", "RECARREGADO")
  await volta()
  assert.deepEqual(entregas(b, "RECARREGADO"), ["ses_a"])
})

test("(2) guard: after an eviction, switching the plugin off in the new setup stops everything", async () => {
  const a = await abrir({ argv: JANELA, pasta: "um" })
  await a.usar("session_list", {}, "ses_a")
  await evictar(a)
  const b = await abrir({ argv: JANELA, pasta: "dois" })
  await b.dispose()
  deixarMensagem("ses_a", "DESLIGADO")
  await volta()
  assert.equal(ativos().length, 0, "no orphan timer from the evicted setup")
  assert.equal(entregas(b, "DESLIGADO").length, 0)
})

test("(2) guard: a location shutdown of ANOTHER directory plus the cleanup stops as before", async () => {
  const s = await abrir({ argv: JANELA, pasta: "um" })
  await s.usar("session_list", {}, "ses_a")
  await emitir("location.shutdown", {}, path.join(casa, "outra-pasta"))
  await s.dispose()
  deixarMensagem("ses_a", "PASTA-ALHEIA")
  await volta()
  assert.equal(ativos().length, 0)
  assert.equal(entregas(s, "PASTA-ALHEIA").length, 0)
})

// --- 3. bridge disk lock -----------------------------------------------------------

test("(3) two instances race on the bridge: exactly one exchange, the message crosses exactly once", async () => {
  const fake = makeRemote("remote-a")
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-race-bridge-"))
  CASAS.push(shared)
  const a = await abrir({ stateDir: shared, remote: fake.remote, argv: ISOLADO, intervalMs: 60_000 })
  const b = await abrir({ stateDir: shared, remote: fake.remote, argv: ISOLADO, intervalMs: 60_000 })
  writeOutMessage(shared, {
    id: "m_race_1",
    to: "ses_far",
    from: "ses_a",
    fromTitle: "Window A",
    text: "RACE-WIRE",
    createdAt: Date.now(),
    destination: "remote-a",
  })

  // Both watchdogs fire at the same time: both instances want the same round.
  await Promise.all([round(a), round(b)])
  const lines = dumpLines(fake.dump)
  assert.equal(lines.length, 1, `only one instance may run the bridge round, got ${lines.length}`)
  assert.equal(
    lines.filter((line) => JSON.stringify(line).includes("RACE-WIRE")).length,
    1,
    "the queued message must cross the wire exactly once",
  )
  assert.equal(outMessages(shared).length, 0, "the confirmed message leaves the queue exactly once")
})

test("(3) a stale lock from a dead process is recovered", async () => {
  const fake = makeRemote("remote-a")
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-stale-lock-"))
  CASAS.push(shared)
  const dead = await deadPid()
  mkdirSync(path.join(shared, "bridge"), { recursive: true, mode: 0o700 })
  writeFileSync(
    lockFile(shared),
    JSON.stringify({ pid: dead, token: "held-by-a-dead-process" }),
    { mode: 0o600 },
  )
  const a = await abrir({ stateDir: shared, remote: fake.remote, argv: ISOLADO, intervalMs: 60_000 })

  await round(a)
  assert.equal(dumpLines(fake.dump).length, 1, "the round runs over a dead holder's lock")
  const lock = JSON.parse(readFileSync(lockFile(shared), "utf8"))
  assert.equal(lock.pid, process.pid, "the lock is rewritten with the new owner")
})

test("(3) a live foreign lock is respected: the round is skipped and the lock is preserved", async () => {
  const fake = makeRemote("remote-a")
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-live-lock-"))
  CASAS.push(shared)
  const planted = JSON.stringify({ pid: process.ppid, token: "held-by-a-live-process" })
  mkdirSync(path.join(shared, "bridge"), { recursive: true, mode: 0o700 })
  writeFileSync(lockFile(shared), planted, { mode: 0o600 })
  const a = await abrir({ stateDir: shared, remote: fake.remote, argv: ISOLADO, intervalMs: 60_000 })

  await round(a)
  assert.equal(dumpLines(fake.dump).length, 0, "a live foreign holder skips the bridge round")
  assert.equal(readFileSync(lockFile(shared), "utf8"), planted, "the foreign lock is untouched")
})

test("(3) disposing releases the lock so another instance can run the bridge", async () => {
  const fake = makeRemote("remote-a")
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-release-lock-"))
  CASAS.push(shared)
  const a = await abrir({ stateDir: shared, remote: fake.remote, argv: ISOLADO, intervalMs: 60_000 })
  await round(a)
  assert.ok(existsSync(lockFile(shared)), "the lock file exists after a bridge round")
  const lock = JSON.parse(readFileSync(lockFile(shared), "utf8"))
  assert.equal(lock.pid, process.pid, "the round's owner holds the lock")
  await a.dispose()
  assert.ok(!existsSync(lockFile(shared)), "dispose releases the lock")
  const b = await abrir({ stateDir: shared, remote: fake.remote, argv: ISOLADO, intervalMs: 60_000 })
  await round(b)
  assert.equal(dumpLines(fake.dump).length, 2, "the next instance runs its own round")
})

// --- 4. timeouts -------------------------------------------------------------------

test("(4) bridge.js gives up on its own when stdin never ends", async () => {
  assert.ok(existsSync(BRIDGE), "bridge.js should exist at the package root")
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-bridge-stall-"))
  CASAS.push(shared)
  const child = spawn(process.execPath, [BRIDGE], {
    env: {
      ...process.env,
      SESSION_MESSAGES_STATE_DIR: shared,
      SESSION_MESSAGES_BRIDGE_TIMEOUT_MS: "400",
    },
    stdio: ["pipe", "pipe", "pipe"],
  })
  LIVE_CHILDREN.push(child)
  let stdout = ""
  let code = null
  let exited = false
  child.stdout.on("data", (chunk) => (stdout += chunk))
  child.on("close", (finished) => {
    code = finished
    exited = true
  })
  // stdin is left OPEN on purpose: nothing external kills the child.
  const deadline = Date.now() + 5000
  while (!exited && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 25))
  }
  assert.ok(exited, "the bridge must exit on its own when stdin stalls")
  assert.notEqual(code, 0, "giving up is a failure, not silence")
  assert.equal(stdout.trim(), "", "no response is produced for a stalled stdin")

  // The same env must not break a normal fast exchange.
  const ok = await runBridge(
    BRIDGE,
    JSON.stringify({ machine: "remote-a", windows: [], messages: [], acks: [] }),
    { SESSION_MESSAGES_STATE_DIR: shared, SESSION_MESSAGES_BRIDGE_TIMEOUT_MS: "400" },
  )
  assert.equal(ok.code, 0, `a fast exchange still succeeds: ${ok.stderr}`)
  assert.deepEqual(
    Object.keys(JSON.parse(ok.stdout)).sort(),
    ["confirmed", "messages", "windows"],
    "the response shape is unchanged",
  )
})

test("(4) the remote timeout comes from options and kills the stalled child", async () => {
  const home = mkdtempSync(path.join(os.tmpdir(), "osm-slow-remote-"))
  CASAS.push(home)
  const beat = path.join(home, "heartbeat")
  const script = path.join(home, "slow-remote.mjs")
  writeFileSync(
    script,
    `import { writeFileSync } from "node:fs";
const beat = process.argv[2];
const tick = () => { try { writeFileSync(beat, String(Date.now())) } catch {} };
tick();
setInterval(tick, 100);
process.stdin.resume();
`,
  )
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-slow-state-"))
  CASAS.push(shared)
  writeOutMessage(shared, {
    id: "m_slow_1",
    to: "ses_far",
    from: "ses_me",
    fromTitle: "Window Me",
    text: "SLOW-WIRE",
    createdAt: Date.now(),
    destination: "remote-slow",
  })
  const a = await abrir({
    stateDir: shared,
    remote: { name: "remote-slow", command: ["node", script, beat] },
    remoteTimeoutMs: 300,
    argv: ISOLADO,
    intervalMs: 60_000,
  })

  const before = rejections.length
  const started = Date.now()
  await round(a)
  const elapsed = Date.now() - started
  assert.ok(
    elapsed < 5000,
    `the round must settle at the configured timeout, took ${elapsed}ms`,
  )
  assert.equal(rejections.length, before, "the timeout left a floating rejection")
  await new Promise((resolve) => setTimeout(resolve, 700))
  const beatAt = Number(readFileSync(beat, "utf8"))
  assert.ok(
    Date.now() - beatAt > 400,
    "the timed-out child must be killed: the heartbeat stopped",
  )
  assert.ok(
    outMessages(shared).some((message) => message.id === "m_slow_1"),
    "the queue stays for the next round",
  )
})

// --- 5. remote from the environment ------------------------------------------------

test("(5) the remote can also come from SESSION_MESSAGES_REMOTE", async () => {
  const fake = makeRemote("remote-e")
  process.env.SESSION_MESSAGES_REMOTE = JSON.stringify(fake.remote)
  const a = await abrir({ argv: ISOLADO, intervalMs: 60_000 })

  await round(a)
  assert.ok(dumpLines(fake.dump).length >= 1, "the env remote is called by the round")
  const listed = contentOf(await a.usar("session_list", {}, "ses_me"))
  assert.ok(listed.includes("remote-e:ses_far"), "the env remote's sessions are listed")
  assert.ok(listed.includes("Far Window"), "the remote listing carries the title")
})

test("(5) the option wins over the env remote", async () => {
  const fakeOption = makeRemote("remote-o")
  const fakeEnv = makeRemote("remote-e")
  process.env.SESSION_MESSAGES_REMOTE = JSON.stringify(fakeEnv.remote)
  const a = await abrir({ remote: fakeOption.remote, argv: ISOLADO, intervalMs: 60_000 })

  await round(a)
  const listed = contentOf(await a.usar("session_list", {}, "ses_me"))
  assert.ok(listed.includes("remote-o:ses_far"), "the option remote is used")
  assert.ok(!listed.includes("remote-e:"), "the env remote is not listed when the option exists")
  assert.equal(dumpLines(fakeEnv.dump).length, 0, "the env remote is never called")
  assert.ok(dumpLines(fakeOption.dump).length >= 1, "the option remote is called")
})

test("(5) an invalid SESSION_MESSAGES_REMOTE means local only, without crashing", async () => {
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-bad-remote-"))
  CASAS.push(shared)
  for (const bad of ["not json at all", '{"name":"remote-e"}']) {
    process.env.SESSION_MESSAGES_REMOTE = bad
    const a = await abrir({ stateDir: shared, argv: ISOLADO, intervalMs: 60_000, pasta: "um" })
    const b = await abrir({ stateDir: shared, argv: ISOLADO, intervalMs: 60_000, pasta: "dois" })
    await a.usar("session_list", {}, "ses_a")
    await b.usar("session_list", {}, "ses_b")

    const before = rejections.length
    await round(a)
    assert.equal(rejections.length, before, "an invalid env left a floating rejection")

    await assert.rejects(
      () => a.usar("session_send", { to: "remote-e:ses_far", text: "SHOULD-FAIL" }, "ses_a"),
      (erro) => String(erro?.message ?? erro).includes("remote-e:ses_far"),
      "with an invalid env there is no remote to send to",
    )
    await a.usar("session_send", { to: "ses_b", text: "STILL-LOCAL" }, "ses_a")
    await round(b)
    assert.equal(b.synthetics.length, 1, "local delivery works with an invalid env remote")
    assert.ok(String(b.synthetics[0].text).includes("STILL-LOCAL"), "the local text goes in full")
    await a.dispose()
    await b.dispose()
  }
})

// --- revisão de ac4c9d2 -------------------------------------------------------------

/** Waits until a file contains a marker (the remote child's start signal). */
async function esperarNoLog(file, marker) {
  const deadline = Date.now() + 5000
  for (;;) {
    try {
      if (readFileSync(file, "utf8").includes(marker)) return
    } catch {
      /* not written yet */
    }
    if (Date.now() > deadline) {
      assert.fail(`the exchange never started (no ${JSON.stringify(marker)} in the log)`)
    }
    await new Promise((resolve) => setTimeout(resolve, 20))
  }
}

test("(revisao 1) remote windows live in the state root: a second instance lists them and sends to them", async () => {
  const fake = makeRemote("remote-a")
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-remote-share-"))
  CASAS.push(shared)
  const a = await abrir({ stateDir: shared, remote: fake.remote, argv: ISOLADO, intervalMs: 60_000 })
  await round(a) // the lock holder receives the remote windows

  // Sanity: the lock holder itself sees them.
  const own = contentOf(await a.usar("session_list", {}, "ses_me"))
  assert.ok(own.includes("remote-a:ses_far"), "the lock holder lists the remote windows")

  // A second instance on the same stateDir (never the lock holder) must see
  // and reach the same remote windows.
  const b = await abrir({ stateDir: shared, argv: ISOLADO, intervalMs: 60_000 })
  const listed = contentOf(await b.usar("session_list", {}, "ses_b"))
  assert.ok(listed.includes("remote-a:ses_far"), "a second instance lists the remote windows")
  assert.ok(listed.includes("Far Window"), "the remote listing carries the title")

  await b.usar(
    "session_send",
    { to: "remote-a:ses_far", text: "DA-SEGUNDA-INSTANCIA" },
    "ses_b",
  )
  const queued = outMessages(shared)
  assert.equal(queued.length, 1, "the send queues a wire message for the lock holder to carry")
  assert.equal(queued[0]?.to, "ses_far", "the wire message targets the bare remote id")
  assert.equal(queued[0]?.from, "ses_b", "the wire message carries the second instance's sender")

  // The lock holder's next exchange carries it; the fake confirms it.
  await round(a)
  assert.equal(
    outMessages(shared).length,
    0,
    "the lock holder carries the second instance's message",
  )
  assert.ok(
    dumpLines(fake.dump).some((line) => JSON.stringify(line).includes("DA-SEGUNDA-INSTANCIA")),
    "the second instance's message crossed the wire",
  )
})

test("(revisao 2) a dispose during an in-flight round never allows a second concurrent exchange", async () => {
  const home = mkdtempSync(path.join(os.tmpdir(), "osm-gate-remote-"))
  CASAS.push(home)
  const log = path.join(home, "exchange.log")
  const gate = path.join(home, "gate")
  const dump = path.join(home, "fake-inputs.jsonl")
  const script = path.join(home, "gate-remote.mjs")
  // The far side logs when the exchange starts, then blocks until the gate
  // file appears: both children alive at once would be observable overlap.
  writeFileSync(
    script,
    `import { appendFileSync, existsSync } from "node:fs";
const log = process.argv[2];
const gate = process.argv[3];
const dump = process.argv[4];
appendFileSync(log, "start\\n");
let raw = "";
process.stdin.on("data", (chunk) => (raw += chunk));
process.stdin.on("end", () => {
  const esperar = () => {
    if (existsSync(gate)) {
      try {
        const input = JSON.parse(raw);
        appendFileSync(dump, JSON.stringify(input) + "\\n", { flag: "a" });
        process.stdout.write(JSON.stringify({
          windows: [],
          messages: [],
          confirmed: (Array.isArray(input.messages) ? input.messages : []).map((m) => m.id),
        }));
      } catch {
        process.exit(1);
      }
      return;
    }
    setTimeout(esperar, 20);
  };
  esperar();
});
process.stdin.resume();
`,
  )
  const shared = mkdtempSync(path.join(os.tmpdir(), "osm-gate-state-"))
  CASAS.push(shared)
  writeOutMessage(shared, {
    id: "m_gate_1",
    to: "ses_far",
    from: "ses_a",
    fromTitle: "Window A",
    text: "GATE-WIRE",
    createdAt: Date.now(),
    destination: "remote-gate",
  })
  const remote = { name: "remote-gate", command: ["node", script, log, gate, dump] }
  const a = await abrir({ stateDir: shared, remote, argv: ISOLADO, intervalMs: 60_000 })
  const b = await abrir({ stateDir: shared, remote, argv: ISOLADO, intervalMs: 60_000 })

  const before = rejections.length
  const flightA = round(a) // the round is in flight
  await esperarNoLog(log, "start") // A's child is inside the exchange
  const disporA = a.dispose() // dispose while the round is in flight
  const flightB = round(b) // fired right away: must not overlap A's exchange
  await new Promise((resolve) => setTimeout(resolve, 250)) // room for a second child (the bug)
  writeFileSync(gate, "go") // let whatever exchange is alive finish
  await Promise.allSettled([flightA, flightB, disporA])
  await assentar()

  assert.equal(rejections.length, before, "the overlapped dispose left a floating rejection")
  assert.equal(dumpLines(dump).length, 1, "exactly one exchange may complete")
  assert.equal(
    dumpLines(dump).filter((line) => JSON.stringify(line).includes("GATE-WIRE")).length,
    1,
    "the queued message crosses the wire exactly once",
  )
})

test("(revisao 3) overlapping setups (the first still awaiting ctx.tool.transform) leave one timer only", async () => {
  let liberar
  const pendente = new Promise((resolve) => {
    liberar = resolve
  })
  const pa = abrir({ argv: JANELA, pasta: "um", transformPendente: pendente })
  await assentar() // the first setup reached the watchdog handoff, awaits transform
  const pb = abrir({ argv: JANELA, pasta: "dois" }) // takes over while the first is pending
  await assentar()
  liberar()
  const [a, b] = await Promise.all([pa, pb])

  assert.equal(ativos().length, 1, "the second setup replaces the first's timer")
  await a.dispose()
  assert.equal(
    ativos().length,
    1,
    "the replaced setup's cleanup leaves no orphan timer behind",
  )

  // The surviving watchdog still serves the inherited session, once.
  await b.usar("session_list", {}, "ses_a")
  deixarMensagem("ses_a", "DO-SOBREVIVENTE")
  await volta()
  assert.deepEqual(entregas(b, "DO-SOBREVIVENTE"), ["ses_a"])

  await b.dispose()
  assert.equal(ativos().length, 0, "no orphan timer at all")
})
