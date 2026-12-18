// Tests the ConfigCreate page: the required name, submitting it with the config, and server errors.
import { describe, it, expect } from "vitest"
import { screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import ConfigCreate from "@/pages/config-create/config-create"
import { renderWithRouter } from "@/test/helpers/render"
import { mockFetch } from "@/test/helpers/fetch-mock"

const submitButton = () => screen.getByRole("button", { name: "Post Configuration" })

describe("ConfigCreate page", () => {
  it("can't be submitted without a name", async () => {
    renderWithRouter(<ConfigCreate />)
    await userEvent.type(screen.getByLabelText("Configuration"), "connectors: 1")
    expect(submitButton()).toBeDisabled()

    await userEvent.click(screen.getByLabelText("Name"))
    await userEvent.tab()
    expect(screen.getByText("Name is required.")).toBeInTheDocument()

    await userEvent.type(screen.getByLabelText("Name"), "my config")
    expect(screen.queryByText("Name is required.")).not.toBeInTheDocument()
    expect(submitButton()).toBeEnabled()
  })

  it("sends the trimmed name and shows a duplicate-name error from the server", async () => {
    const fetchMock = mockFetch({
      "/v1/config": { status: 409, json: { code: 409, message: "a config named 'my config' already exists" } },
    })
    renderWithRouter(<ConfigCreate />)
    await userEvent.type(screen.getByLabelText("Name"), " my config ")
    await userEvent.type(screen.getByLabelText("Configuration"), "connectors: 1")
    await userEvent.click(submitButton())

    expect(await screen.findByText("a config named 'my config' already exists")).toBeInTheDocument()
    expect(fetchMock.mock.calls[0]![0]).toBe("/v1/config?name=my%20config")
    // the form keeps its contents so the name can be corrected
    expect(screen.getByLabelText("Configuration")).toHaveValue("connectors: 1")
  })
})
