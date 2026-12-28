// Tests the RunDetail page: error state when the run can't load, and the Succeeded/Running views on success.
import { describe, it, expect } from "vitest"
import { screen } from "@testing-library/react"
import RunDetail from "@/pages/run-detail/run-detail"
import { renderWithRouter } from "@/test/helpers/render"
import { mockFetch, mockFetchReject } from "@/test/helpers/fetch-mock"

function renderAt(id: string) {
  return renderWithRouter(<RunDetail />, {
    path: "/runs/:id",
    route: `/runs/${id}`,
  })
}

describe("RunDetail page", () => {
  // A failed fetch shows the not-found error state.
  it("shows the error state when the run cannot be loaded", async () => {
    mockFetchReject()

    renderAt("missing")

    expect(await screen.findByText("Run not found")).toBeInTheDocument()
  })

  // A finished successful run shows id, Succeeded badge, config link, and result message.
  it("renders run id, status, details, and result on success", async () => {
    mockFetch({
      "/v1/run/": {
        json: {
          runId: "run-42",
          configId: "cfg-1",
          startTime: "2023-11-14T22:13:20Z",
          endTime: "2023-11-14T22:13:50Z",
          runResult: { status: true, hasFailingDocs: false, message: "all good" },
          runType: "FULL",
          done: true,
        },
      },
    })

    renderAt("run-42")

    expect(await screen.findByText("run-42")).toBeInTheDocument()
    expect(screen.getByText("Succeeded")).toBeInTheDocument()
    expect(screen.getByText("cfg-1")).toBeInTheDocument()
    expect(screen.getByText("all good")).toBeInTheDocument()
  })

  // A sub-second run shows its fractional duration instead of rounding to 0s.
  it("shows the duration in fractional seconds", async () => {
    mockFetch({
      "/v1/run/": {
        json: {
          runId: "run-7",
          configId: "cfg-1",
          startTime: "2023-11-14T22:13:20Z",
          endTime: "2023-11-14T22:13:20.250Z",
          runResult: { status: true, hasFailingDocs: false, connectorResults: [], message: "ok" },
          runType: "LOCAL",
          done: true,
        },
      },
    })
    renderAt("run-7")
    expect(await screen.findByText("0.250s")).toBeInTheDocument()
  })

  // An in-progress run (not done, no result) shows the Running badge.
  it("shows a Running badge for an in-progress run", async () => {
    mockFetch({
      "/v1/run/": {
        json: {
          runId: "run-99",
          configId: "cfg-1",
          startTime: "2023-11-14T22:13:20Z",
          endTime: null,
          runResult: null,
          runType: null,
          done: false,
        },
      },
    })

    renderAt("run-99")

    expect(await screen.findByText("run-99")).toBeInTheDocument()
    expect(screen.getByText("Running")).toBeInTheDocument()
  })
})
