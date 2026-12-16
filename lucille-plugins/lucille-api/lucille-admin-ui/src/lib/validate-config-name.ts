export type ConfigNameValidation = { valid: true } | { valid: false; message: string }

const MAX_LENGTH = 100
const PATTERN = /^[A-Za-z0-9][A-Za-z0-9 ._-]*$/

/**
 * Checks a config name against the server's format rules (RunnerManager.createConfig), so the user sees a
 * problem before submitting. Only the server can tell whether the name is already in use.
 */
export function validateConfigName(name: string): ConfigNameValidation {
  const trimmed = name.trim()

  if (trimmed === "") {
    return { valid: false, message: "Name is required." }
  }
  if (trimmed.length > MAX_LENGTH) {
    return { valid: false, message: `Name cannot be longer than ${MAX_LENGTH} characters.` }
  }
  if (!PATTERN.test(trimmed)) {
    return {
      valid: false,
      message:
        "Name must start with a letter or digit, and contain only letters, digits, spaces, hyphens, underscores and periods.",
    }
  }
  return { valid: true }
}
