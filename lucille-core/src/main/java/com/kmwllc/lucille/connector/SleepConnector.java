package com.kmwllc.lucille.connector;

import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.Connector;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.ConnectorException;
import com.kmwllc.lucille.core.Publisher;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.typesafe.config.Config;

@AutoService(Connector.class)
public class SleepConnector extends AbstractConnector {

  private final int duration;

  public static final Spec SPEC = SpecBuilder.connector().requiredNumber("durationMs").build();

  public SleepConnector(Config config) {
    super(config);
    this.duration = config.getInt("durationMs");
  }

  @Override
  public void execute(Publisher publisher) throws ConnectorException {
    try {
      Thread.sleep(duration);
    } catch (InterruptedException e) {
      throw new ConnectorException("Sleep was interrupted", e);
    }
  }
}
