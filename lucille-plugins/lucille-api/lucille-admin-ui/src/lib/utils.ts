import { type ClassValue, clsx } from "clsx"
import { twMerge } from "tailwind-merge"

export type ApiInstant = string | number | null | undefined

export function cn(...inputs: ClassValue[]) {
  return twMerge(clsx(inputs))
}

const MAX_ERROR_MESSAGE_LENGTH = 300

function truncate(text: string): string {
  if (text.length <= MAX_ERROR_MESSAGE_LENGTH) return text
  return `${text.slice(0, MAX_ERROR_MESSAGE_LENGTH - 1)}…`
}

function tryParseJson(text: string): { ok: true; value: unknown } | { ok: false } {
  try {
    return { ok: true, value: JSON.parse(text) }
  } catch {
    return { ok: false }
  }
}

export async function errorMessageFrom(res: Response): Promise<string> {
  const statusLine = `${res.status} ${res.statusText}`.trim() || "Request failed"
  const body = (await res.text().catch(() => "")).trim()

  if (!body) return statusLine

  const parsed = tryParseJson(body)
  if (parsed.ok) {
    const message = (parsed.value as Record<string, unknown> | null)?.message
    return typeof message === "string" ? truncate(message) : statusLine
  }

  return truncate(body)
}

export function formatBytes(bytes: number): string {
  if (bytes === 0) return "0 Bytes"
  const k = 1024
  const sizes = ["Bytes", "KB", "MB", "GB", "TB"]
  const i = Math.floor(Math.log(bytes) / Math.log(k))
  return `${(bytes / Math.pow(k, i)).toFixed(1)} ${sizes[i]}`
}
/**
 * Normalize an API instant to epoch milliseconds, or NaN when absent/invalid.
 */
export function toEpochMs(value: ApiInstant): number {
  if (value === null || value === undefined || value === "") return Number.NaN
  if (typeof value === "number") return value * 1000
  const asNumber = Number(value)
  if (!Number.isNaN(asNumber) && value.trim() !== "") return asNumber * 1000
  return new Date(value).getTime()
}

/** Format an API instant as a locale date-time string, or a dash when absent. */
export function formatInstant(value: ApiInstant): string {
  const ms = toEpochMs(value)
  if (Number.isNaN(ms)) return value ? String(value) : "—"
  return new Date(ms).toLocaleString()
}

/** Format the time between two API instants as hours, minutes and fractional seconds */
export function formatDuration(
  start: ApiInstant,
  end: ApiInstant,
): string {
  if (start === null || start === undefined || start === "") return "—"
  const startMs = toEpochMs(start)
  const endMs = end === null || end === undefined || end === "" ? Date.now() : toEpochMs(end)
  if (Number.isNaN(startMs) || Number.isNaN(endMs)) return "—"
  const totalMs = Math.max(0, Math.round(endMs - startMs))
  const hours = Math.floor(totalMs / 3_600_000)
  const minutes = Math.floor((totalMs % 3_600_000) / 60_000)
  const seconds = ((totalMs % 60_000) / 1000).toFixed(3)
  if (hours > 0) return `${hours}h ${minutes}m ${seconds}s`
  if (minutes > 0) return `${minutes}m ${seconds}s`
  return `${seconds}s`
}
