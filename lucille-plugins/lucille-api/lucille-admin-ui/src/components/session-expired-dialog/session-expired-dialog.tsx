import { LogIn } from "lucide-react"
import { Button } from "@/components/ui/button/button"
import { useAuth } from "@/lib/auth-context"
import styles from "./session-expired-dialog.module.css"

/**
 * Modal notice shown when the API rejects the stored token (it expired, or the API restarted).
 * Acknowledging it logs out, which sends the user to the login page.
 */
export function SessionExpiredDialog() {
  const { sessionExpired, logout } = useAuth()
  if (!sessionExpired) return null

  return (
    <div className={styles.overlay}>
      <div
        className={styles.dialog}
        role="alertdialog"
        aria-modal="true"
        aria-labelledby="session-expired-title"
        aria-describedby="session-expired-message"
      >
        <h2 id="session-expired-title" className={styles.title}>Session expired</h2>
        <p id="session-expired-message" className={styles.message}>
          Your session is no longer valid, for example because the API was restarted. You will be taken
          to the login screen to sign in again.
        </p>
        <div className={styles.actions}>
          <Button variant="default" onClick={logout} autoFocus>
            <LogIn className="mr-2 h-4 w-4" aria-hidden="true" />
            Go to login
          </Button>
        </div>
      </div>
    </div>
  )
}
