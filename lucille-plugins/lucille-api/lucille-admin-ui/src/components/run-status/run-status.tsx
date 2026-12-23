import type { Run } from "@/types/api"
import type { RunStatus, RunTone } from "./run-status.types"
import styles from "./run-status.module.css"

// Running until done; then Failed, Succeeded, or Partial success if some documents failed.
export function runStatus(run: Run): RunStatus {
  if (!run.done) {
    return { label: "Running", tone: "running" }
  }
  if (run.runResult) {
    if (!run.runResult.status) {
      return { label: "Failed", tone: "failure" }
    }
    return run.runResult.hasFailingDocs
      ? { label: "Partial success", tone: "warning" }
      : { label: "Succeeded", tone: "success" }
  }
  return { label: "Failed", tone: "failure" }
}

const toneClass: Record<RunTone, string | undefined> = {
  running: styles.running,
  success: styles.success,
  failure: styles.failure,
  warning: styles.warning,
}

export function RunStatusBadge({ run }: { run: Run }) {
  const status = runStatus(run)
  return <span className={`${styles.badge} ${toneClass[status.tone]}`}>{status.label}</span>
}
