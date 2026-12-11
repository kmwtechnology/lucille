// Tests ErrorMessage: full text by default, collapse with an expand toggle only past the limit.
import { describe, it, expect } from "vitest"
import { render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { ErrorMessage } from "@/components/error-message/error-message"

describe("ErrorMessage", () => {
  // Acceptance criterion: a normal validation error is never cut off.
  it("shows a long validation message in full with no ellipsis or toggle", () => {
    const message = "Invalid configuration provided: " + "stage type com.example.Nope not found.".repeat(20)
    render(<ErrorMessage message={message} />)
    expect(screen.getByText(message)).toBeInTheDocument()
    expect(screen.queryByRole("button")).not.toBeInTheDocument()
  })

  // Past the limit the text is cut with an ellipsis and can be expanded, then collapsed again.
  it("collapses past maxLength and expands on demand", async () => {
    const message = "a".repeat(50) + "TAIL"
    render(<ErrorMessage message={message} maxLength={50} />)
    expect(screen.getByText(`${"a".repeat(50)}…`, { exact: false })).toBeInTheDocument()
    expect(screen.queryByText("TAIL", { exact: false })).not.toBeInTheDocument()

    await userEvent.click(screen.getByRole("button", { name: "Show full message" }))
    expect(screen.getByText(message, { exact: false })).toBeInTheDocument()

    await userEvent.click(screen.getByRole("button", { name: "Show less" }))
    expect(screen.queryByText("TAIL", { exact: false })).not.toBeInTheDocument()
  })

  // A message exactly at the limit is not truncated.
  it("does not collapse a message exactly at maxLength", () => {
    render(<ErrorMessage message={"b".repeat(20)} maxLength={20} />)
    expect(screen.queryByRole("button")).not.toBeInTheDocument()
  })
})
