// Tests the ConfigDetail page: error state when the config can't load, and the rendered name/date/chips/sections on success.
import { describe, it, expect } from "vitest"
import { screen } from "@testing-library/react"
import ConfigDetail from "@/pages/config-detail/config-detail"
import { renderWithRouter } from "@/test/helpers/render"
import { mockFetch, mockFetchReject } from "@/test/helpers/fetch-mock"

function renderAt(id: string) {
  return renderWithRouter(<ConfigDetail />, {
    path: "/configs/:id",
    route: `/configs/${id}`,
  })
}

describe("ConfigDetail page", () => {
  // A failed fetch shows the not-found error state instead of crashing.
  it("shows the error state when the config cannot be loaded", async () => {
    mockFetchReject()

    renderAt("missing")

    expect(await screen.findByText("Configuration not found")).toBeInTheDocument()
  })

  // The server's message for a missing config contains its ID, which isn't shown.
  it("doesn't show the ID of a config that no longer exists", async () => {
    mockFetch({ "/v1/config/": { status: 404, json: { message: "Configuration with ID abc-123 not found." } } })

    renderAt("abc-123")

    expect(await screen.findByText("It may have been deleted.")).toBeInTheDocument()
    expect(screen.queryByText(/abc-123/)).not.toBeInTheDocument()
  })

  // On success the page shows the name, date and the connectors/pipelines/indexer sections.
  it("renders the config name, date, chips, and section cards on success", async () => {
    mockFetch({
      "/v1/config/": {
        json: {
          configId: "abc-123",
          name: "my config",
          createdAt: "2026-12-16T18:00:00Z",
          config: {
            connectors: [{ name: "conn1", class: "com.kmwllc.lucille.connector.CSVConnector", pipeline: "p1" }],
            pipelines: [{ name: "p1", stages: [] }],
            indexer: { type: "CSV" },
          },
        },
      },
    })

    renderAt("abc-123")

    expect(await screen.findByRole("heading", { name: "my config" })).toBeInTheDocument()
    expect(screen.getByText(`Created ${new Date("2026-12-16T18:00:00Z").toLocaleString()}`)).toBeInTheDocument()
    // the ID isn't displayed, but can still be copied for use with the API
    expect(screen.queryByText("abc-123")).not.toBeInTheDocument()
    expect(screen.getByRole("button", { name: "Copy configuration ID" })).toBeInTheDocument()
    expect(screen.getByText(/Connectors \(1\)/)).toBeInTheDocument()
    expect(screen.getByText(/Pipelines \(1\)/)).toBeInTheDocument()
    expect(screen.getByText("Indexer")).toBeInTheDocument()
  })
})
