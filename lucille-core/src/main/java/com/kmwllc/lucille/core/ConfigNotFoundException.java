package com.kmwllc.lucille.core;

/**
 * Thrown by {@link RunnerManager} when a config ID does not refer to a stored config.
 */
public class ConfigNotFoundException extends RunnerManagerException {

  private static final long serialVersionUID = 1L;

  public ConfigNotFoundException(String message) {
    super(message);
  }
}
