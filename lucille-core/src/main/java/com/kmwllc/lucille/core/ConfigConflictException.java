package com.kmwllc.lucille.core;

/**
 * Thrown by {@link RunnerManager} when a request is valid but conflicts with the current state: the config is locked by a
 * running run, a config with the same key already exists, or the manager is at its config capacity.
 */
public class ConfigConflictException extends RunnerManagerException {

  private static final long serialVersionUID = 1L;

  public ConfigConflictException(String message) {
    super(message);
  }
}
