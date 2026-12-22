// Tests the RunDetail page: error state when the run can't load, and the Succeeded/Running views on success.
import { describe, it, expect } from "vitest"
import { screen, waitFor } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import RunDetail, { StartRun } from "@/pages/run-detail/run-detail"
import { renderWithRouter } from "@/test/helpers/render"
import { mockFetch, mockFetchReject } from "@/test/helpers/fetch-mock"

function renderAt(id: string) {
  return renderWithRouter(<RunDetail />, {
    path: "/runs/:id",
    route: `/runs/${id}`,
  })
}

const storedConfig = { configId: "cfg-1", name: "my config", createdAt: "2026-12-16T18:00:00Z", config: {} }

const finishedRun = {
  runId: "run-42",
  configId: "cfg-1",
  configName: "my config",
  startTime: "2023-11-14T22:13:20Z",
  endTime: "2023-11-14T22:13:50Z",
  runResult: null,
  runType: "LOCAL",
  done: true,
  error: null,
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
      "/v1/config/": { json: storedConfig },
      "/v1/run/": {
        json: {
          runId: "run-42",
          configId: "cfg-1",
          configName: "my config",
          startTime: "2023-11-14T22:13:20Z",
          endTime: "2023-11-14T22:13:50Z",
          runResult: { status: true, message: "all good", runId: "run-42" },
          runType: "FULL",
          done: true,
        },
      },
    })

    renderAt("run-42")

    expect(await screen.findByText("run-42")).toBeInTheDocument()
    expect(screen.getByText("Succeeded")).toBeInTheDocument()
    expect(screen.getByRole("link", { name: "my config" })).toHaveAttribute("href", "/configs/cfg-1")
    expect(screen.getByText("all good")).toBeInTheDocument()
  })

  // A sub-second run shows its fractional duration instead of rounding to 0s.
  it("shows the duration in fractional seconds", async () => {
    mockFetch({
      "/v1/config/": { json: storedConfig },
      "/v1/run/": {
        json: {
          runId: "run-7",
          configId: "cfg-1",
          configName: "my config",
          startTime: "2023-11-14T22:13:20Z",
          endTime: "2023-11-14T22:13:20.250Z",
          runResult: { status: true, connectorResults: [], message: "ok", runId: "run-7" },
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
      "/v1/config/": { json: storedConfig },
      "/v1/run/": {
        json: {
          runId: "run-99",
          configId: "cfg-1",
          configName: "my config",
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

  // Only a 404 means the config was deleted: the name then has nothing to link to.
  it("shows a deleted config's name without a link", async () => {
    mockFetch({ "/v1/config/": { status: 404, json: { message: "not found" } }, "/v1/run/": { json: finishedRun } })
    renderAt("run-42")
    expect(await screen.findByText("my config (deleted)")).toBeInTheDocument()
    expect(screen.queryByRole("link", { name: /my config/ })).not.toBeInTheDocument()
  })

  it("keeps the link when the config check fails for another reason", async () => {
    const fetchMock = mockFetch({
      "/v1/config/": { status: 500, json: { message: "boom" } },
      "/v1/run/": { json: finishedRun },
    })
    renderAt("run-42")
    expect(await screen.findByRole("link", { name: "my config" })).toBeInTheDocument()
    await waitFor(() => expect(fetchMock.mock.calls.some(([url]) => String(url).includes("/v1/config/"))).toBe(true))
    expect(screen.queryByText(/deleted/)).not.toBeInTheDocument()
  })
})

describe("StartRun page", () => {
  it("lists configs by name and starts the chosen one by ID", async () => {
    const fetchMock = mockFetch({ "/v1/config": { json: [storedConfig] }, "/v1/run": { json: { runId: "run-1" } } })
    renderWithRouter(<StartRun />)
    await userEvent.selectOptions(await screen.findByLabelText("Configuration"), "my config")
    await userEvent.click(screen.getByRole("button", { name: "Start Run" }))
    const runCall = fetchMock.mock.calls.find(([url]) => url === "/v1/run")!
    expect(JSON.parse(runCall[1]?.body as string)).toEqual({ configId: "cfg-1" })
  })
})
