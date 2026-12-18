// Tests the Configs page: empty state, error state, and a row per config with the pagination summary on success.
import { describe, it, expect, vi } from "vitest"
import { screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import Configs from "@/pages/configs/configs"
import { renderWithRouter } from "@/test/helpers/render"
import { mockFetch, mockFetchReject } from "@/test/helpers/fetch-mock"

describe("Configs page", () => {
  // An empty response shows the "no configs yet" empty state.
  it("shows the empty state when there are no configs", async () => {
    mockFetch({ "/v1/config": { json: [] } })

    renderWithRouter(<Configs />)

    expect(await screen.findByText("No configurations yet")).toBeInTheDocument()
  })

  // A failed fetch shows the error state rather than a blank list.
  it("shows the error state when the fetch fails", async () => {
    mockFetchReject()

    renderWithRouter(<Configs />)

    expect(await screen.findByText("An error has occurred")).toBeInTheDocument()
    expect(screen.getByText("Unable to load configuration data")).toBeInTheDocument()
  })

  // On success each config is a row and the pagination summary reflects the count.
  it("renders a row per config and the pagination summary on success", async () => {
    mockFetch({
      "/v1/config": {
        json: [
          {
            configId: "cfg-b",
            name: "zebra",
            createdAt: "2026-12-16T18:00:00Z",
            config: { connectors: [{ name: "c1" }], pipelines: [{ name: "p1" }], indexer: { type: "CSV" } },
          },
          {
            configId: "cfg-a",
            name: "apple",
            createdAt: "2026-12-15T18:00:00Z",
            config: { connectors: [], pipelines: [], indexer: { class: "x.y.SolrIndexer" } },
          },
        ],
      },
    })

    renderWithRouter(<Configs />)

    expect(await screen.findByText("apple")).toBeInTheDocument()
    // rows keep the API's order, and show the name and creation date, not the ID
    const rows = screen.getAllByRole("row").slice(1)
    expect(rows[0]).toHaveTextContent("zebra")
    expect(rows[0]).toHaveTextContent(new Date("2026-12-16T18:00:00Z").toLocaleString())
    expect(rows[1]).toHaveTextContent("apple")
    expect(screen.queryByText("cfg-a")).not.toBeInTheDocument()
    expect(screen.getByText("SolrIndexer")).toBeInTheDocument()
    expect(screen.getByText("1–2 of 2 configs")).toBeInTheDocument()
  })

  it("names the config in the delete prompt", async () => {
    mockFetch({
      "/v1/config": { json: [{ configId: "cfg-a", name: "apple", createdAt: "2026-12-15T18:00:00Z", config: {} }] },
    })
    const confirm = vi.fn(() => false)
    vi.stubGlobal("confirm", confirm)
    renderWithRouter(<Configs />)

    await userEvent.click(await screen.findByRole("button", { name: "Delete configuration apple" }))
    expect(confirm).toHaveBeenCalledWith('Delete configuration "apple"? This cannot be undone.')
  })
})
