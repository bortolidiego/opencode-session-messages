import { Plugin } from "@opencode/plugin/tui"
import { clearVisible, markVisible, resolveStateDir } from "./state.js"

// TUI part of the package: publishes the visible session route into
// open/<pid>.json every 2 s so the server (this process's child) can adopt
// that session even before any tool runs. It never throws.
const POLL_MS = 2000

export default Plugin.define({
  id: "opencode-session-messages-tui",
  setup(context) {
    const stateDir = resolveStateDir(context?.options?.stateDir)
    const visibleSession = () => {
      try {
        const route = context.ui.router.current()
        return route?.type === "session" &&
          typeof route.sessionID === "string" &&
          route.sessionID !== ""
          ? route.sessionID
          : null
      } catch {
        return null
      }
    }
    const update = () => {
      try {
        const sessionID = visibleSession()
        markVisible(stateDir, sessionID)
      } catch {
        /* the TUI never crashes */
      }
    }
    clearVisible(stateDir)
    update()
    const timer = setInterval(update, POLL_MS)
    return () => {
      clearInterval(timer)
      clearVisible(stateDir)
    }
  },
})
