/**
 * Outcome of one connector within a run (ConnectorResult), including its own
 * document counts.
 */
export interface ConnectorResult {
  connectorName: string
  status: boolean
  numSucceeded: number
  numFailed: number
  numDropped: number
}

/**
 * Outcome of a completed run (RunResult). `status` true means success;
 * `hasFailingDocs` means some documents failed, so with a true status the run is
 * a partial success. `message` is the human-readable run summary.
 * `connectorResults` has one entry per connector that ran, in order.
 */
export interface RunResult {
  status: boolean
  hasFailingDocs: boolean
  connectorResults: ConnectorResult[]
  message: string
}

/**
 * Why a run failed before producing a RunResult (e.g. a connector couldn't be
 * constructed). The root cause fields name the innermost cause, and repeat
 * className/message when there is none.
 */
export interface RunError {
  className: string
  message: string | null
  rootCauseClassName: string
  rootCauseMessage: string | null
}

export interface Run {
  runId: string
  configId: string
  startTime: string | null
  endTime: string | null
  runResult: RunResult | null
  runType: string | null
  done: boolean
  error: RunError | null
}

export interface ConfigObject {
  connectors?: Array<Record<string, unknown>>
  pipelines?: Array<{ name?: string; stages?: Array<Record<string, unknown>> }>
  indexer?: { type?: string; class?: string; [key: string]: unknown }
  [key: string]: unknown
}

/**
 * Response shape of GET /v1/config: a map keyed by config UUID.
 */
export type ConfigMap = Record<string, ConfigObject>
