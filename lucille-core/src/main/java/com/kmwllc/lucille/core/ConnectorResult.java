package com.kmwllc.lucille.core;

/**
 * Represents the outcome of an execution of a specific connector feeding to a specific pipeline.
 * Contains a status as well as a message to be included in a run summary.
 */
public class ConnectorResult {

  private final String connectorName;
  // true indicates success, false indicates failure
  private final boolean status;

  private final long numFailed;
  private final long numSucceeded;
  private final long numDropped;

  private final String message;

  public ConnectorResult(Connector connector, PublisherImpl publisher,
      boolean status, String errorMsg) {
    this(connector, publisher, status, errorMsg, null);
  }

  public ConnectorResult(Connector connector, PublisherImpl publisher,
      boolean status, String errMsg, Double durationSecs) {
    this.connectorName = connector.getName();
    this.status = status;
    if (publisher != null) {
      this.numFailed = publisher.numFailed();
      this.numSucceeded = publisher.numSucceeded();
      this.numDropped = publisher.numDropped();
    } else {
      this.numFailed = 0;
      this.numSucceeded = 0;
      this.numDropped = 0;
    }
    this.message = formatMessage(connector, publisher != null, status, errMsg, durationSecs);
  }

  public String getConnectorName() {
    return connectorName;
  }

  public boolean getStatus() {
    return status;
  }

  public long getNumSucceeded() {
    return numSucceeded;
  }

  public long getNumFailed() {
    return numFailed;
  }

  public long getNumDropped() {
    return numDropped;
  }

  public boolean hasFailingDocs() {
    return numFailed > 0;
  }

  public boolean hasDocs() {
    return numFailed + numSucceeded + numDropped > 0;
  }

  public String toString() {
    return message;
  }

  private String formatMessage(Connector connector, boolean hasPublisher,
      boolean status, String errMsg, Double durationSecs) {
    String msg = connector.getName() + ": ";
    msg += status ? "complete. " : "ERROR. ";
    if (status) {
      if (!hasPublisher) {
        msg += "No pipeline configured.";
      } else {
        msg += numSucceeded + " docs succeeded. " + numFailed + " docs " + (numFailed > 0 ? "FAILED. " : "failed. ")
            + numDropped + " docs dropped.";
      }
    } else {
      msg += errMsg;
    }
    if (durationSecs != null) {
      msg = String.format("%s Time: %.2f secs.", msg, durationSecs);
    }

    if (connector.getMessage() != null) {
      msg += "\nMessage from " + connector.getName() + ": " + connector.getMessage();
    }

    return msg;
  }
}
