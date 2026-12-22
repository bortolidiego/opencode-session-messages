#!/usr/bin/env node
import {
  SAFE_MACHINE,
  applyIncomingMessages,
  confirmOutMessages,
  ensureBridge,
  isPlainObject,
  liveWireWindows,
  readOutQueue,
  resolveStateDir,
  storePeerWindows,
} from "./state.js"

const BRIDGE_TIMEOUT_MS_DEFAULT = 8000

function resolveBridgeTimeoutMs() {
  const raw = Number(process.env.SESSION_MESSAGES_BRIDGE_TIMEOUT_MS)
  return Number.isFinite(raw) && raw > 0 ? raw : BRIDGE_TIMEOUT_MS_DEFAULT
}

async function readStdin() {
  const chunks = []
  for await (const chunk of process.stdin) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks).toString("utf8")
}

export async function runBridge() {
  let raw
  try {
    raw = await readStdin()
  } catch {
    process.exitCode = 1
    return
  }
  let input
  try {
    input = JSON.parse(raw)
  } catch {
    process.exitCode = 1
    return
  }
  if (!isPlainObject(input)) {
    process.exitCode = 1
    return
  }
  if (typeof input.machine !== "string" || !SAFE_MACHINE.test(input.machine.trim())) {
    process.exitCode = 1
    return
  }
  if (!Array.isArray(input.windows) || !Array.isArray(input.messages)) {
    process.exitCode = 1
    return
  }
  if (input.acks !== undefined && !Array.isArray(input.acks)) {
    process.exitCode = 1
    return
  }
  const machine = input.machine.trim()
  const root = resolveStateDir()
  try {
    ensureBridge(root)
    confirmOutMessages(root, input.acks ?? [], machine)
    const confirmed = applyIncomingMessages(root, machine, input.messages)
    storePeerWindows(root, machine, input.windows)
    const windows = liveWireWindows(root)
    const messages = readOutQueue(root, machine)
    process.stdout.write(JSON.stringify({ windows, messages, confirmed }))
  } catch (erro) {
    process.stderr.write(
      `opencode-session-messages-bridge: ${String(erro?.message ?? erro)}\n`,
    )
    process.exitCode = 1
  }
}

// Give up on a stalled stdin: the peer ends by itself before the caller's
// transport timeout if its env is left at the default.
const deadlineTimer = setTimeout(() => process.exit(1), resolveBridgeTimeoutMs())
try {
  await runBridge()
} finally {
  clearTimeout(deadlineTimer)
}
