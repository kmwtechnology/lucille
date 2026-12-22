import { useState } from "react"
import { ERROR_MESSAGE_MAX_LENGTH } from "@/lib/constants"
import styles from "./error-message.module.css"

interface ErrorMessageProps {
  message: string
  /** Characters shown before the message is collapsed. Defaults to ERROR_MESSAGE_MAX_LENGTH. */
  maxLength?: number
}

/**
 * Renders an error message in full unless it exceeds maxLength, in which case it is cut with an
 * ellipsis and a toggle lets the user expand it to the whole message. Renders inline, so callers
 * supply the surrounding styled element.
 */
export function ErrorMessage({ message, maxLength = ERROR_MESSAGE_MAX_LENGTH }: ErrorMessageProps) {
  const [expanded, setExpanded] = useState(false)
  const truncated = message.length > maxLength
  const text = truncated && !expanded ? `${message.slice(0, maxLength)}…` : message

  return (
    <span className={styles.message}>
      {text}
      {truncated && (
        <>
          {" "}
          <button
            type="button"
            className={styles.toggle}
            aria-expanded={expanded}
            onClick={() => setExpanded((value) => !value)}
          >
            {expanded ? "Show less" : "Show full message"}
          </button>
        </>
      )}
    </span>
  )
}
