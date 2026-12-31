import { Link as RouterLink, useNavigate } from "react-router-dom"
import { Link } from "@/components/ui/link/link"
import { Link as LinkIcon, Play } from "lucide-react"
import { useFetch } from "@/hooks/use-fetch"
import { formatDuration, formatInstant, toEpochMs } from "@/lib/utils"
import { RUN_POLL_INTERVAL_MS } from "@/lib/constants"
import type { ConnectorResult, Run } from "@/types/api"
import { RunStatusBadge } from "@/components/run-status/run-status"
import { LoadingText } from "@/components/loading-text/loading-text"
import { ErrorState } from "@/components/error-state/error-state"
import { EmptyState } from "@/components/empty-state/empty-state"
import { Pagination } from "@/components/pagination/pagination"
import { usePagination } from "@/hooks/use-pagination"
import styles from "./runs.module.css"

function startTimeMs(run: Run): number {
  const ms = toEpochMs(run.startTime)
  return Number.isNaN(ms) ? 0 : ms
}

type DocCount = "numSucceeded" | "numFailed" | "numDropped"

// Total of one document count across the run's connectors, or a dash if the run has no result yet.
function totalDocs(run: Run, count: DocCount): number | string {
  if (!run.runResult || run.runResult.connectorResults.length === 0) return "—"
  return run.runResult.connectorResults.reduce((sum: number, cr: ConnectorResult) => sum + cr[count], 0)
}

function StartRunLink() {
  return (
    <Link className={styles.startButton} to="/runs/new">
      <Play className="mr-2 h-4 w-4 flex-shrink-0" /> Start New Run
    </Link>
  )
}

function RunRow({ run }: { run: Run }) {
  const navigate = useNavigate()
  const to = `/runs/${encodeURIComponent(run.runId)}`

  return (
    <tr
      className={styles.row}
      onClick={() => navigate(to)}
      tabIndex={0}
      onKeyDown={(e) => {
        if (e.key === "Enter") navigate(to)
      }}
    >
      <td className={styles.idCell}>
        <span className={styles.idWrap}>
          <LinkIcon className={styles.idIcon} aria-hidden="true" />
          <RouterLink
            className={styles.rowId}
            to={to}
            title={run.runId}
            onClick={(e) => e.stopPropagation()}
            onKeyDown={(e) => e.stopPropagation()}
          >
            {run.runId}
          </RouterLink>
        </span>
      </td>
      <td>
        <RunStatusBadge run={run} />
      </td>
      <td className={styles.idCell}>
        <RouterLink
          className={styles.configId}
          to={`/configs/${encodeURIComponent(run.configId)}`}
          title={run.configId}
          onClick={(e) => e.stopPropagation()}
          onKeyDown={(e) => e.stopPropagation()}
        >
          {run.configId}
        </RouterLink>
      </td>
      <td className={styles.nowrap}>{formatInstant(run.startTime)}</td>
      <td className={styles.numeric}>{totalDocs(run, "numSucceeded")}</td>
      <td className={styles.numeric}>{totalDocs(run, "numFailed")}</td>
      <td className={styles.numeric}>{totalDocs(run, "numDropped")}</td>
      <td className={styles.numeric}>
        {run.done ? formatDuration(run.startTime, run.endTime) : "In progress"}
      </td>
    </tr>
  )
}

export default function Runs() {
  const runs = useFetch<Run[]>("/v1/run", { pollIntervalMs: RUN_POLL_INTERVAL_MS })

  const sorted =
    runs.status === "success"
      ? [...runs.data].sort((a, b) => startTimeMs(b) - startTimeMs(a))
      : []
  const pagination = usePagination(sorted, 10)

  return (
    <div className={styles.page}>
      <div className={styles.pageHeader}>
        <div>
          <h1 className={styles.pageTitle}>Runs</h1>
          <p className={styles.pageSubtitle}>Monitor and start Lucille pipeline runs</p>
        </div>
        <StartRunLink />
      </div>

      {runs.status === "loading" ? (
        <LoadingText />
      ) : runs.status === "error" ? (
        <ErrorState title="An error has occurred" subtext="Unable to load runs data" />
      ) : sorted.length === 0 ? (
        <EmptyState
          icon={Play}
          title="No runs yet"
          subtext="Start a run from an existing configuration to see it here."
          action={<StartRunLink />}
        />
      ) : (
        <>
          <div className={styles.tableWrap}>
            <table className={styles.table}>
              <thead>
                <tr>
                  <th className={styles.th}>Run ID</th>
                  <th className={styles.th}>Status</th>
                  <th className={styles.th}>Config</th>
                  <th className={styles.th}>Started</th>
                  <th className={styles.thNumeric}>Docs succeeded</th>
                  <th className={styles.thNumeric}>Docs failed</th>
                  <th className={styles.thNumeric}>Docs dropped</th>
                  <th className={styles.thNumeric}>Duration</th>
                </tr>
              </thead>
              <tbody>
                {pagination.pageItems.map((run) => (
                  <RunRow key={run.runId} run={run} />
                ))}
              </tbody>
            </table>
          </div>
          <Pagination state={pagination} label="runs" />
        </>
      )}
    </div>
  )
}
