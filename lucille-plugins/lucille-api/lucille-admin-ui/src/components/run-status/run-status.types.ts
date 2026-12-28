export type RunTone = "running" | "success" | "failure" | "warning"

export interface RunStatus {
  label: string
  tone: RunTone
}
