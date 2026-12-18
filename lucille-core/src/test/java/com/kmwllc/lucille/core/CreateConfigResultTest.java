package com.kmwllc.lucille.core;

import static org.junit.Assert.assertThrows;

import org.junit.Test;

public class CreateConfigResultTest {

  @Test
  public void testInvalidConfigId() {
    assertThrows(IllegalArgumentException.class, () -> new CreateConfigResult(null, "name", java.time.Instant.now()));
  }

}
