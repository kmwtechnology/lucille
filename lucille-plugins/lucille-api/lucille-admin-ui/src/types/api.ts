/**
 * Outcome of one connector within a run (ConnectorResult), including its own
 * document counts.
 */
export interface ConnectorResult {
  name: string
  status: boolean
  numSucceeded: number
  numFailed: number
  numDropped: number
}

/**
 * Outcome of a completed run (RunResult). `status` true means success;
 * `message` is the human-readable run summary. `connectorResults` has one
 * entry per connector that ran, in order.
 */
export interface RunResult {
  status: boolean
  connectorResults: ConnectorResult[]
  message: string
  runId: string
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
  /** The config's name when the run started, kept if the config is later deleted. */
  configName: string
  startTime: string | number | null
  endTime: string | number | null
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
 * A config as returned by GET /v1/config/{configId}, and in the array returned by
 * GET /v1/config (newest first).
 */
export interface StoredConfig {
  configId: string
  name: string
  /** ISO-8601 */
  createdAt: string
  config: ConfigObject
}
