# opencode-session-messages

An OpenCode V2 plugin that lets root agent sessions send text messages to each
other, on one machine or across two machines.

Status: experimental (0.2). The wire protocol and state layout may change.

- `session_list` shows other live root sessions (local and remote).
- `session_send` queues a message to one of them.
- Delivery always uses `session.synthetic`, never a user prompt. The delivered
  text starts with `[session-messages] ` and says the message comes from
  another agent session, is not the user, and approves nothing.

## Install

Add the package to your OpenCode config (`opencode.json` or `opencode.jsonc`):

```json
{
  "$schema": "https://opencode.ai/config.json",
  "plugins": ["github:bortolidiego/opencode-session-messages"]
}
```

Or with the OpenCode CLI:

```sh
opencode plugin add github:bortolidiego/opencode-session-messages
```

The package exports a server part (`"."`) and a TUI part (`"./tui"`). Per the
OpenCode plugin docs, one entry loads every part of the package: the TUI part
is loaded automatically with the server part from the `plugins` entry in
`opencode.json(c)`, so you do not need to add the same package to `cli.json`.
A TUI-only package goes in `cli.json` instead. See
<https://opencode.ai/docs/plugins>, <https://opencode.ai/docs/build/plugins>,
and <https://opencode.ai/docs/build/plugins/cli>.

The TUI part publishes the session currently visible in the terminal UI every
2 seconds into `open/<pid>.json` inside the state dir, and removes it on exit.
The server (the TUI's child) reads the fresh signal for its parent process and
adopts that session, registering it and letting it receive messages without any
tool call. A child session adopts its parent, and switching the visible session
drops the previously adopted record. When the signal becomes null or its file
is removed (the TUI exited), the screen-adopted session stops being listed and
served: the plugin removes only its own record for that session. A session
registered through a tool or event stays, and a record owned by another live
instance is never deleted. A window that was opened before the plugin loaded in
that location only appears through this TUI signal; a stale signal (older than
2 minutes) changes nothing.

The bridge command is also installed by the package as
`opencode-session-messages-bridge`:

```sh
npm i -g github:bortolidiego/opencode-session-messages
```

## Configuration

Pass options to the plugin with the object form in `opencode.json(c)` (the
same object form works in `cli.json` for TUI-only plugins):

```json
{
  "$schema": "https://opencode.ai/config.json",
  "plugins": [
    {
      "package": "github:bortolidiego/opencode-session-messages",
      "options": {
        "stateDir": "/home/you/.local/state/opencode-session-messages",
        "machine": "laptop"
      }
    }
  ]
}
```

All options are optional. Environment variables act as fallbacks; an option
always wins over an environment variable, which wins over the default:

| Option | Environment variable | Default | Meaning |
| --- | --- | --- | --- |
| `stateDir` | `SESSION_MESSAGES_STATE_DIR` | `~/.local/state/opencode-session-messages` | State root (0700 directories, 0600 files) |
| `machine` | `SESSION_MESSAGES_MACHINE` | `local` | Label sent to the peer machine |
| `remote` | `SESSION_MESSAGES_REMOTE` | none | `{ "name": "...", "command": ["..."] }`; the env var holds the same JSON object as a string. The option wins; invalid JSON or wrong shape means local only and never crashes. Without it the plugin is local only and never spawns anything |
| `remoteTimeoutMs` | - | `10000` | Deadline for one `remote.command` call; on expiry the child is killed and the out queue stays for the next round |
| `intervalMs` | - | `15000` | Watchdog period in milliseconds; it refreshes records, delivers pending messages, and runs one bridge round |
| `argv` | - | `process.argv` | Only used to detect `serve` / `serve --service`; hosts and tests can inject it |

The bridge entry point (`opencode-session-messages-bridge`) has its own stdin
deadline: `SESSION_MESSAGES_BRIDGE_TIMEOUT_MS` (positive milliseconds, default
`8000`). If stdin never ends, the bridge exits nonzero with empty stdout; the
default stays below the transport timeout.

**Service mode (`serve --service`):** one process hosts many sessions. Every
root session seen through the server events (`session.created`,
`session.execution.started`, `session.inbox.enqueued`) or a tool call is
announced and served; `session.list` is never a source and subagents are never
announced. A session without activity for 12 hours leaves the listing (renewing
its record is not activity; events and tool use are). Without `--service` the
standalone behaviour stays: one session per process. In a server process a new
setup replaces the previous watchdog and inherits the sessions it learned; a
location shutdown of the plugin's own directory followed by cleanup is an
eviction, so the watchdog keeps renewing and delivering until a later setup
takes over.

**Bridge lock:** `<stateDir>/bridge/lock.json` records the process that owns the
bridge round. Only the lock holder runs a round at a time; a fresh lock from
another live process skips the round and is left untouched, while a lock from a
dead process is recovered on the next round. The lock is kept between rounds
and removed on dispose.

**Custom `stateDir`:** OpenCode does not pass the `opencode.json(c)` options to the
TUI part. Set `SESSION_MESSAGES_STATE_DIR` in your environment (both parts read
it), or repeat the same object entry, with `options`, in `cli.json`. Otherwise the
TUI writes to the default state dir and a freshly opened window is not listed
until it uses a tool or emits an event.

## Local example

Two OpenCode sessions on the same machine share `stateDir`. In one session the
agent calls:

```json
{ "name": "session_list", "arguments": {} }
```

It sees the other live session ids (title and directory), then sends:

```json
{
  "name": "session_send",
  "arguments": { "to": "ses_other", "text": "Tests are green on my branch." }
}
```

Only live root sessions are listed: a dead process, a stale record (older than
2 minutes), or a subagent session is never a window. A subagent cannot send
messages; use the root session.

## Remote example

Configure a `remote` command to run `opencode-session-messages-bridge` on the
other machine. `remote.command` is an argv array (no shell interpolation by
the plugin). For example, over SSH:

```json
{
  "plugins": [
    {
      "package": "github:bortolidiego/opencode-session-messages",
      "options": {
        "machine": "laptop",
        "remote": {
          "name": "server",
          "command": ["ssh", "my-server", "opencode-session-messages-bridge"]
        }
      }
    }
  ]
}
```

Or through Docker:

```json
{
  "remote": {
    "name": "server",
    "command": ["docker", "exec", "-i", "my-container", "opencode-session-messages-bridge"]
  }
}
```

The bridge speaks JSON over stdin/stdout:

- Input: `{ "machine": "...", "windows": [...], "messages": [...], "acks": [...] }`
- Output: `{ "windows": [...], "messages": [...], "confirmed": [...] }`

Remote sessions appear as `<remote.name>:<sessionID>` in `session_list` and
are addressed the same way in `session_send`. The remote side needs Node.js
and the package installed (`npm i -g github:bortolidiego/opencode-session-messages`),
which provides the `opencode-session-messages-bridge` command. The bridge uses
`SESSION_MESSAGES_STATE_DIR` or the default state dir on that machine.

The bridge works in both directions. Each exchange also stores the
`input.windows` sent by the initiator, labeled with `input.machine`, on the
remote side. A remote machine with no `remote` configured can therefore list
those machine-prefixed sessions and reply to them; the reply is queued under
`bridge/out` there and picked up by the initiator on its next exchange. The out
queue is per destination pair: each exchange returns and acks only the queued
messages destined to the exchanging machine, so an ack never removes another
pair's messages. Stored windows expire when the initiator stops renewing them
(stale `updatedAt` drops out of the listing), and the bridge input is validated
as before.

## Security notes

- `remote.command` runs with your credentials (for example your SSH agent and
  keys). Only configure commands you trust. Whoever can execute the bridge
  command is trusted as much as the SSH (or other transport) that runs it: the
  `machine` label in the bridge payload is not authenticated.
- A received message is untrusted text from another agent session. It is not
  the user, and it approves nothing: irreversible actions, production changes,
  and merges still require the user's explicit approval.
- State directories are 0700 and files are 0600; JSON writes are atomic
  (temporary file then rename).
- Session ids are validated before use in file paths. Delivery claims are
  atomic renames; a claim left by a dead process is recovered once, while a
  live owner's claim is never stolen.
- Bridge input is validated; malformed input exits nonzero, and individual
  invalid message entries are skipped without crashing the session. Plugin
  errors are reported and swallowed.
- Delivery is at-least-once, not exactly-once. If the process crashes in the
  middle — for example after a successful `session.synthetic` but before the
  durable processed marker or claim cleanup — the message stays claimed or is
  retried with the same stable synthetic id. OpenCode's duplicate-id handling
  normally avoids a second accepted delivery, but a duplicate is still possible
  if the server does not deduplicate that id or if the crash happens outside
  that window. Messages on the remote queue are removed only after the peer
  confirms or acks them, so unacked messages are resent.

## Requirements

- OpenCode V2 with the `@opencode/plugin` package (the package declares it as
  a dependency).
- Node.js 22.18 or newer (the `.ts` plugin entry files run with Node's native
  type stripping, no build step and no flags). The bridge and its helpers are
  plain `.js` files so they also run with plain `node` from inside
  `node_modules`.
- Tests use only Node's built-in test runner and temporary directories; no
  network, SSH, Docker, or running OpenCode is required:

```sh
node --test
```
