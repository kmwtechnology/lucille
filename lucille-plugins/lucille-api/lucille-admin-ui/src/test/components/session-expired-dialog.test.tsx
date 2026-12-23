// Tests the session-expired notice: shown after a 401 with a stored token, logs out on acknowledge.
import { afterEach, beforeEach, describe, it, expect, vi } from "vitest"
import { act, render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { AuthProvider, useAuth } from "@/lib/auth-context"
import { SessionExpiredDialog } from "@/components/session-expired-dialog/session-expired-dialog"
import { getToken, notifyUnauthorized, setToken } from "@/lib/auth-token"
import { mockFetch } from "@/test/helpers/fetch-mock"

function Probe() {
  const { status } = useAuth()
  return <div data-testid="status">{status}</div>
}

function renderApp() {
  return render(
    <AuthProvider>
      <Probe />
      <SessionExpiredDialog />
    </AuthProvider>,
  )
}

describe("SessionExpiredDialog", () => {
  beforeEach(() => {
    sessionStorage.clear()
    mockFetch({ "/v1/auth-info": { json: { authEnabled: true } } })
  })
  afterEach(() => {
    sessionStorage.clear()
    vi.restoreAllMocks()
  })

  // A 401 while holding a token shows the notice and keeps the user where they are until they act.
  it("shows the notice on a 401 and keeps the token until acknowledged", async () => {
    setToken("stale")
    renderApp()
    expect(await screen.findByText("authenticated")).toBeInTheDocument()
    expect(screen.queryByRole("alertdialog")).not.toBeInTheDocument()

    act(() => notifyUnauthorized())

    expect(await screen.findByRole("alertdialog")).toHaveTextContent("Session expired")
    expect(getToken()).toBe("stale")
  })

  // Acknowledging clears the token, which moves the app to the unauthenticated state (login redirect).
  it("logs out when the user continues to login", async () => {
    setToken("stale")
    renderApp()
    await screen.findByText("authenticated")
    act(() => notifyUnauthorized())

    await userEvent.click(await screen.findByRole("button", { name: /go to login/i }))

    expect(getToken()).toBeNull()
    expect(screen.getByTestId("status")).toHaveTextContent("unauthenticated")
    expect(screen.queryByRole("alertdialog")).not.toBeInTheDocument()
  })

  // Without a token there is no session to expire, so no notice appears.
  it("does not show the notice when there is no token", async () => {
    renderApp()
    await screen.findByText("unauthenticated")
    act(() => notifyUnauthorized())
    expect(screen.queryByRole("alertdialog")).not.toBeInTheDocument()
  })
})
