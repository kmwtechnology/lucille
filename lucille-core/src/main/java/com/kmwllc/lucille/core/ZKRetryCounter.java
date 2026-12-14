package com.kmwllc.lucille.core;

import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.typesafe.config.Config;
import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.shared.SharedCount;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The default {@link RetryCounter}: keeps a count of deliveries for each document in ZooKeeper, under
 * /LucilleCounters/{kafka.consumerGroupId}/, so that the count is shared by all Workers.
 *
 * <p> {@link #add} counts the current delivery and returns true once the document has been delivered more than
 * worker.maxRetries + 1 times without a Worker finishing it: worker.maxRetries is how many times a document that
 * crashed a Worker is processed again. With 0, a document that crashed a Worker is not processed again. The Worker
 * removes the count once it has finished the document, whether it was processed successfully or a stage threw an
 * exception for it, so the count grows only when a Worker stops mid-document and Kafka delivers the document again.
 */
public class ZKRetryCounter implements RetryCounter {

  public static final Spec SPEC = SpecBuilder.withoutDefaults()
      .requiredString("connectString").build();

  private static final Logger docLogger = LoggerFactory.getLogger("com.kmwllc.lucille.core.DocLogger");
  private final CuratorFramework curatorFramework;
  private final int maxRetries;

  private final String retryCounterPrefix;

  public ZKRetryCounter(Config config) {
    this.maxRetries = ConfigUtils.getIntOrDefault(config, "worker.maxRetries", 3);
    this.retryCounterPrefix = "/LucilleCounters/" + config.getString("kafka.consumerGroupId") + "/";

    RetryPolicy retryPolicy = new ExponentialBackoffRetry(1000, 3);
    this.curatorFramework = CuratorFrameworkFactory.newClient(config.getString("zookeeper.connectString"), retryPolicy);
    curatorFramework.start();
  }

  @Override
  public boolean add(Document document) {
    String counterPath = getCounterPath(document);
    int deliveries = 0;
    try (SharedCount counter = new SharedCount(curatorFramework, counterPath, 0)) {
      counter.start();
      deliveries = counter.getCount();
      counter.setCount(++deliveries);
    } catch (Exception e) {
      docLogger.error("Couldn't access retry counter for doc {}", document.getId(), e);
    }
    // if we weren't able to access the retry counter we optimistically assume the document
    // has not exceeded the max
    // the first delivery is not a retry, so maxRetries + 1 deliveries are allowed
    return deliveries > maxRetries + 1;
  }

  @Override
  public void remove(Document document) {
    String counterPath = getCounterPath(document);
    try {
      curatorFramework.delete().quietly().deletingChildrenIfNeeded().forPath(counterPath);
    } catch (Exception e) {
      docLogger.error("Couldn't delete retry counter for doc {}", document.getId(), e);
    }
  }

  @Override
  public void close() {
    curatorFramework.close();
  }

  private String getCounterPath(Document document) {
    if (document instanceof KafkaDocument doc) {
      return retryCounterPrefix + doc.getTopic() + "/" + doc.getRunId() + "/" + doc.getKey() + "___" + doc.getPartition() + "_"
          + doc.getOffset();
    }
    return retryCounterPrefix + "NON_KAFKA/" + document.getRunId() + "/" + document.getId();
  }
}
