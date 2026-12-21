import { randomBytes } from "node:crypto"
import {
  chmodSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs"
import os from "node:os"
import path from "node:path"

export const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/
export const SAFE_MACHINE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/
export const LIVE_MS = 2 * 60_000
export const DEFAULT_STATE_DIR_NAME = "opencode-session-messages"
export const CLAIM_SUFFIX = /\.claim-(\d+)-[0-9a-f]+$/
export const SOURCE = "opencode-session-messages"

export function isPlainObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value)
}

export function resolveStateDir(stateDirOption) {
  const option = typeof stateDirOption === "string" ? stateDirOption.trim() : ""
  if (option) return path.resolve(option)
  const env =
    typeof process.env.SESSION_MESSAGES_STATE_DIR === "string"
      ? process.env.SESSION_MESSAGES_STATE_DIR.trim()
      : ""
  if (env) return path.resolve(env)
  return path.join(os.homedir(), ".local", "state", DEFAULT_STATE_DIR_NAME)
}

export function ensureDir(dir) {
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  chmodSync(dir, 0o700)
}

export function ensureStateBase(root) {
  ensureDir(root)
  ensureDir(path.join(root, "sessions"))
}

export function ensureInbox(root, sessionID) {
  ensureDir(root)
  ensureDir(path.join(root, "inbox"))
  ensureDir(path.join(root, "inbox", sessionID))
}

export function ensureBridge(root) {
  ensureDir(root)
  ensureDir(path.join(root, "bridge"))
  ensureDir(path.join(root, "bridge", "out"))
  ensureDir(path.join(root, "bridge", "processed"))
}

export function markVisible(stateDir, sessionID) {
  try {
    const root = resolveStateDir(stateDir)
    ensureDir(root)
    const openDir = path.join(root, "open")
    ensureDir(openDir)
    writeJsonAtomic(path.join(openDir, `${process.pid}.json`), {
      sessionID: sessionID === null || sessionID === undefined ? null : String(sessionID),
      updatedAt: Date.now(),
    })
  } catch {
    /* the TUI never crashes */
  }
}

export function clearVisible(stateDir) {
  try {
    const root = resolveStateDir(stateDir)
    rmSync(path.join(root, "open", `${process.pid}.json`), { force: true })
  } catch {
    /* idempotent */
  }
}

export function writeJsonAtomic(file, value) {
  ensureDir(path.dirname(file))
  const temporary = `${file}.tmp-${process.pid}-${randomBytes(4).toString("hex")}`
  try {
    writeFileSync(temporary, JSON.stringify(value), { mode: 0o600 })
    chmodSync(temporary, 0o600)
    renameSync(temporary, file)
  } catch (erro) {
    try {
      rmSync(temporary, { force: true })
    } catch {
      /* temporary file already gone */
    }
    throw erro
  }
}

export function readJson(file) {
  try {
    const value = JSON.parse(readFileSync(file, "utf8"))
    return isPlainObject(value) ? value : undefined
  } catch {
    return undefined
  }
}

export function processAlive(pid) {
  if (typeof pid !== "number" || !Number.isInteger(pid) || pid <= 0) return false
  try {
    process.kill(pid, 0)
    return true
  } catch (erro) {
    return erro?.code === "EPERM"
  }
}

export function oneLine(value, fallback = "") {
  const text = typeof value === "string" ? value : fallback
  return text.replace(/[\u0000-\u001f\u007f]/g, " ")
}

export function sessionRecordLive(record) {
  if (!record || record.parentID) return false
  const updatedAt = Number(record.updatedAt)
  if (!Number.isFinite(updatedAt) || updatedAt <= 0) return false
  if (Date.now() - updatedAt >= LIVE_MS) return false
  return processAlive(Number(record.pid))
}

export function listLiveSessionRecords(root, excludeID) {
  let names
  try {
    names = readdirSync(path.join(root, "sessions"))
  } catch {
    return []
  }
  const found = []
  for (const name of names) {
    if (!name.endsWith(".json")) continue
    const id = name.slice(0, -".json".length)
    if (!SAFE_ID.test(id) || id === excludeID) continue
    const record = readJson(path.join(root, "sessions", name))
    if (!record || !sessionRecordLive(record)) continue
    found.push({ id, record })
  }
  found.sort((a, b) => a.id.localeCompare(b.id))
  return found
}

export function liveWireWindows(root, excludeID) {
  return listLiveSessionRecords(root, excludeID).map(({ id, record }) => ({
    id,
    title: oneLine(record.title, "(no title)"),
    directory: oneLine(record.directory),
    updatedAt: Number(record.updatedAt),
  }))
}

export function baseMessageID(name) {
  return path.basename(name).replace(CLAIM_SUFFIX, "").replace(/\.json$/, "")
}

export function parseWireWindow(raw) {
  if (!isPlainObject(raw)) return undefined
  if (typeof raw.id !== "string" || !SAFE_ID.test(raw.id)) return undefined
  const updatedAt = Number(raw.updatedAt)
  if (!Number.isFinite(updatedAt) || updatedAt <= 0) return undefined
  if (Date.now() - updatedAt >= LIVE_MS) return undefined
  return {
    id: raw.id,
    title: oneLine(raw.title, "(no title)"),
    directory: oneLine(raw.directory),
    updatedAt,
  }
}

export function parseWireMessage(raw) {
  if (!isPlainObject(raw)) return undefined
  if (typeof raw.id !== "string" || !SAFE_ID.test(raw.id)) return undefined
  if (typeof raw.to !== "string" || !SAFE_ID.test(raw.to)) return undefined
  if (typeof raw.from !== "string" || !SAFE_ID.test(raw.from)) return undefined
  if (typeof raw.text !== "string") return undefined
  const createdAt = Number(raw.createdAt)
  if (!Number.isFinite(createdAt)) return undefined
  return {
    id: raw.id,
    to: raw.to,
    from: raw.from,
    fromTitle: typeof raw.fromTitle === "string" ? raw.fromTitle : "(no title)",
    text: raw.text,
    createdAt,
    destination:
      typeof raw.destination === "string" && SAFE_MACHINE.test(raw.destination)
        ? raw.destination
        : undefined,
  }
}

export function readOutQueue(root, destination) {
  let names
  try {
    names = readdirSync(path.join(root, "bridge", "out"))
  } catch {
    return []
  }
  const messages = []
  for (const name of names) {
    if (!name.endsWith(".json")) continue
    const message = parseWireMessage(readJson(path.join(root, "bridge", "out", name)))
    if (!message) continue
    if (destination !== undefined && message.destination !== destination) continue
    messages.push(message)
  }
  return messages.sort((a, b) => a.createdAt - b.createdAt || a.id.localeCompare(b.id))
}

export function processedIDs(root) {
  let names
  try {
    names = readdirSync(path.join(root, "bridge", "processed"))
  } catch {
    return []
  }
  const ids = new Set()
  for (const name of names) {
    if (!name.endsWith(".json")) continue
    const id = name.slice(0, -".json".length)
    if (SAFE_ID.test(id)) ids.add(id)
  }
  return [...ids].sort()
}

export function confirmOutMessages(root, ids, destination) {
  for (const id of ids) {
    if (typeof id !== "string" || !SAFE_ID.test(id)) continue
    const file = path.join(root, "bridge", "out", `${id}.json`)
    if (destination !== undefined) {
      const raw = readJson(file)
      if (!raw || raw.destination !== destination) continue
    }
    try {
      rmSync(file, { force: true })
    } catch {
      /* already gone */
    }
  }
}

/**
 * Applies valid wire messages to the local inbox once each, using the peer
 * machine label as the sender prefix. Invalid entries are skipped; ids are
 * deduplicated before full validation so one malformed entry cannot be reused
 * as a second valid entry in the same batch.
 */
export function storePeerWindows(root, machine, rawWindows) {
  if (typeof machine !== "string" || !SAFE_MACHINE.test(machine)) return
  ensureBridge(root)
  const now = Date.now()
  const windows = []
  for (const raw of rawWindows) {
    const window = parseWireWindow(raw)
    if (window) windows.push(window)
  }
  const file = path.join(root, "bridge", "remotes.json")
  const current = readJson(file)
  const peers = new Map()
  if (current && Array.isArray(current.peers)) {
    for (const peer of current.peers) {
      if (!isPlainObject(peer)) continue
      if (typeof peer.machine !== "string" || !SAFE_MACHINE.test(peer.machine)) continue
      if (!Array.isArray(peer.windows)) continue
      peers.set(peer.machine, {
        machine: peer.machine,
        receivedAt: Number(peer.receivedAt) || 0,
        windows: peer.windows,
      })
    }
  }
  peers.set(machine, { machine, receivedAt: now, windows })
  writeJsonAtomic(file, { peers: [...peers.values()] })
}

export function storedPeerWindows(root) {
  const data = readJson(path.join(root, "bridge", "remotes.json"))
  if (!data || !Array.isArray(data.peers)) return []
  const now = Date.now()
  const found = []
  for (const peer of data.peers) {
    if (!isPlainObject(peer)) continue
    if (typeof peer.machine !== "string" || !SAFE_MACHINE.test(peer.machine)) continue
    const receivedAt = Number(peer.receivedAt)
    if (!Number.isFinite(receivedAt) || now - receivedAt >= LIVE_MS) continue
    if (!Array.isArray(peer.windows)) continue
    for (const raw of peer.windows) {
      const window = parseWireWindow(raw)
      if (!window) continue
      found.push({
        id: `${peer.machine}:${window.id}`,
        title: window.title,
        directory: window.directory,
        updatedAt: window.updatedAt,
      })
    }
  }
  return found.sort((a, b) => a.id.localeCompare(b.id))
}

export function applyIncomingMessages(root, prefix, rawMessages) {
  const confirmed = new Set()
  const seen = new Set()
  for (const raw of rawMessages) {
    if (!isPlainObject(raw)) continue
    if (typeof raw.id !== "string" || !SAFE_ID.test(raw.id)) continue
    if (seen.has(raw.id)) continue
    seen.add(raw.id)
    const message = parseWireMessage(raw)
    if (!message) continue
    const marker = path.join(root, "bridge", "processed", `${message.id}.json`)
    if (!existsSync(marker)) {
      ensureInbox(root, message.to)
      writeJsonAtomic(path.join(root, "inbox", message.to, `${message.id}.json`), {
        from: `${prefix}:${message.from}`,
        fromTitle: message.fromTitle,
        text: message.text,
        createdAt: message.createdAt,
        machine: prefix,
      })
      ensureBridge(root)
      writeJsonAtomic(marker, { id: message.id })
    }
    if (existsSync(marker)) confirmed.add(message.id)
  }
  return [...confirmed]
}
