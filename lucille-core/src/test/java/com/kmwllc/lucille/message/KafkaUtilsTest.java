package com.kmwllc.lucille.message;

import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.KafkaDocument;
import com.kmwllc.lucille.util.StoringAppender;
import com.typesafe.config.Config;
import com.kmwllc.lucille.core.ConfigValidator;
import com.typesafe.config.ConfigFactory;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.junit.Test;

import java.util.Map;
import java.util.Properties;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class KafkaUtilsTest {

  @Test
  public void testCreateConsumerProps() {
    Config directConfig = ConfigFactory.load("KafkaUtilsTest/consumer-conf/direct.conf");
    Config externalConfig = ConfigFactory.load("KafkaUtilsTest/consumer-conf/external.conf");
    Properties directProps = KafkaUtils.createConsumerProps(directConfig, "test-client-1");
    Properties externalProps = KafkaUtils.createConsumerProps(externalConfig, "test-client-1");
    assertThat(directProps.size(), equalTo(externalProps.size()));
    for (Object key : directProps.keySet()) {
      assertThat(String.format("%s should be present in both configs.", key), externalProps.containsKey(key), equalTo(true));
      assertThat(String.format("%s should match.", key), directProps.get(key.toString()).toString(),
          equalTo(externalProps.get(key.toString()).toString()));
    }
  }

  @Test
  public void testCreateProducerProps() {
    Config directConfig = ConfigFactory.load("KafkaUtilsTest/producer-conf/direct.conf");
    Config externalConfig = ConfigFactory.load("KafkaUtilsTest/producer-conf/external.conf");
    Properties directProps = KafkaUtils.createProducerProps(directConfig);
    Properties externalProps = KafkaUtils.createProducerProps(externalConfig);
    assertThat(directProps.size(), equalTo(externalProps.size()));
    for (Object key : directProps.keySet()) {
      assertThat(String.format("%s should be present in both configs.", key), externalProps.containsKey(key), equalTo(true));
      assertThat(String.format("%s should match.", key), directProps.get(key.toString()).toString(),
          equalTo(externalProps.get(key.toString()).toString()));
    }

    // Idempotence must be enabled on all producers to guarantee per-partition ordering for
    // streaming-mode operations on the same document. Verify it cannot be omitted or overridden.
    assertThat(directProps.get("enable.idempotence").toString(), equalTo("true"));
    assertThat(externalProps.get("enable.idempotence").toString(), equalTo("true"));

    // Verify that a property file explicitly setting enable.idempotence=false is overridden
    Config overrideConfig = ConfigFactory.load("KafkaUtilsTest/producer-conf/external-idempotence-off.conf");
    Properties overrideProps = KafkaUtils.createProducerProps(overrideConfig);
    assertThat(overrideProps.get("enable.idempotence").toString(), equalTo("true"));

    // buffer.memory must be at least 32MB (Kafka's default) regardless of maxRequestSize,
    // so the async producer has room to buffer multiple records
    Config smallMaxRequest = ConfigFactory.parseString("kafka { bootstrapServers: \"localhost:9092\", maxRequestSize: 1048576, maxPollIntervalMs: 300000, consumerGroupId: \"test\" }");
    Properties smallProps = KafkaUtils.createProducerProps(smallMaxRequest);
    assertTrue(Long.parseLong(smallProps.get("buffer.memory").toString()) >= 33_554_432L);

    // buffer.memory grows if maxRequestSize exceeds 32MB
    Config largeMaxRequest = ConfigFactory.parseString("kafka { bootstrapServers: \"localhost:9092\", maxRequestSize: 67108864, maxPollIntervalMs: 300000, consumerGroupId: \"test\" }");
    Properties largeProps = KafkaUtils.createProducerProps(largeMaxRequest);
    assertTrue(Long.parseLong(largeProps.get("buffer.memory").toString()) >= 67_108_864L);
  }

  @Test
  public void testCreateEventTopicWhenExists() throws Exception {
    try (MockedStatic<Admin> admin = Mockito.mockStatic(Admin.class)) {
      KafkaFuture future = Mockito.mock(KafkaFuture.class);
      TopicExistsException topicExistsException = new TopicExistsException("test");
      ExecutionException executionException = new ExecutionException(topicExistsException);
      Mockito.doThrow(executionException).when(future).get();

      CreateTopicsResult result = Mockito.mock(CreateTopicsResult.class);
      Mockito.doReturn(future).when(result).all();

      AdminClient adminClient = Mockito.mock(AdminClient.class);
      Mockito.doReturn(result).when(adminClient).createTopics(Mockito.any(), Mockito.any());

      admin.when(() -> Admin.create((Properties)Mockito.any())).thenReturn(adminClient);

      Config directConfig = ConfigFactory.load("KafkaUtilsTest/producer-conf/direct.conf");
      assertFalse(KafkaUtils.createEventTopic(directConfig, "pipeline1", "run1"));
    }
  }

  @Test
  public void testArbitraryAdminProps() throws Exception {
    try (MockedStatic<Admin> admin = Mockito.mockStatic(Admin.class)) {
      KafkaFuture future = Mockito.mock(KafkaFuture.class);
      TopicExistsException topicExistsException = new TopicExistsException("test");
      ExecutionException executionException = new ExecutionException(topicExistsException);
      Mockito.doThrow(executionException).when(future).get();

      CreateTopicsResult result = Mockito.mock(CreateTopicsResult.class);
      Mockito.doReturn(future).when(result).all();

      AdminClient adminClient = Mockito.mock(AdminClient.class);
      Mockito.doReturn(result).when(adminClient).createTopics(Mockito.any(), Mockito.any());

      ArgumentCaptor<Properties> captor = ArgumentCaptor.forClass(Properties.class);
      admin.when(() -> Admin.create(captor.capture())).thenReturn(adminClient);

      Config directConfig = ConfigFactory.load("KafkaUtilsTest/admin-conf/direct.conf");
      KafkaUtils.createEventTopic(directConfig, "pipeline1", "run1");

      Properties captured = captor.getValue();
      assertEquals("localhost:1234", captured.getProperty("bootstrap.servers"));
    }
  }

  @Test
  public void testCreateEventTopicWhenDoesNotExist() throws Exception {
    try (MockedStatic<Admin> admin = Mockito.mockStatic(Admin.class)) {
      KafkaFuture future = Mockito.mock(KafkaFuture.class);

      CreateTopicsResult result = Mockito.mock(CreateTopicsResult.class);
      Mockito.doReturn(future).when(result).all();

      AdminClient adminClient = Mockito.mock(AdminClient.class);
      Mockito.doReturn(result).when(adminClient).createTopics(Mockito.any(), Mockito.any());

      admin.when(() -> Admin.create((Properties)Mockito.any())).thenReturn(adminClient);

      Config directConfig = ConfigFactory.load("KafkaUtilsTest/producer-conf/direct.conf");
      assertTrue(KafkaUtils.createEventTopic(directConfig, "pipeline1", "run1"));
    }
  }

  // a multi-broker cluster needs the event topic replicated, with min.insync.replicas, so it survives a broker loss
  @Test
  public void testCreateEventTopicReplicationAndMinInsyncReplicas() throws Exception {
    try (MockedStatic<Admin> admin = Mockito.mockStatic(Admin.class)) {
      KafkaFuture future = Mockito.mock(KafkaFuture.class);
      CreateTopicsResult result = Mockito.mock(CreateTopicsResult.class);
      Mockito.doReturn(future).when(result).all();

      AdminClient adminClient = Mockito.mock(AdminClient.class);
      ArgumentCaptor<List<NewTopic>> captor = ArgumentCaptor.forClass(List.class);
      Mockito.doReturn(result).when(adminClient).createTopics(captor.capture(), Mockito.any());

      admin.when(() -> Admin.create((Properties) Mockito.any())).thenReturn(adminClient);

      Config config = ConfigFactory.parseString(BASE_KAFKA
          + "kafka.eventTopicReplicationFactor: 3\nkafka.eventTopicMinInsyncReplicas: 2\n");
      KafkaUtils.createEventTopic(config, "pipeline1", "run1");

      NewTopic topic = captor.getValue().get(0);
      assertEquals((short) 3, topic.replicationFactor());
      assertEquals("2", topic.configs().get(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG));
    }
  }

  @Test
  public void testCreateConsumerPropsArbitrary() {
    Config directConfig = ConfigFactory.load("KafkaUtilsTest/consumer-conf/direct-arbitrary.conf");
    Config externalConfig = ConfigFactory.load("KafkaUtilsTest/consumer-conf/external-arbitrary.conf");
    Properties directProps = KafkaUtils.createConsumerProps(directConfig, "test-client-1");
    Properties externalProps = KafkaUtils.createConsumerProps(externalConfig, "test-client-1");

    assertThat(directProps.size(), equalTo(externalProps.size()));
    for (Object key : directProps.keySet()) {
      // we overwrite this in external-arbitrary to ensure property file values get overwritten
      if (key == "bootstrap.servers") {
        continue;
      }

      assertThat(String.format("%s should be present in both configs.", key), externalProps.containsKey(key), equalTo(true));
      assertThat(String.format("%s should match.", key), directProps.get(key.toString()).toString(),
          equalTo(externalProps.get(key.toString()).toString()));
    }

    // checking values, but also types, from our arbitrary props
    assertEquals("string", directProps.get("myString"));
    assertEquals(true, directProps.get("myBoolean"));
    assertEquals(123, directProps.get("myNumber"));

    assertEquals("string", externalProps.get("myString"));
    assertEquals(true, externalProps.get("myBoolean"));
    assertEquals(123, externalProps.get("myNumber"));

    // also make sure that the properties overwrite from the file
    // file has it specified as localhost:9092
    assertEquals("localhost:1234", externalProps.get("bootstrap.servers"));
  }

  @Test
  public void testCreateProducerPropsArbitrary() {
    Config directConfig = ConfigFactory.load("KafkaUtilsTest/producer-conf/direct-arbitrary.conf");
    Config externalConfig = ConfigFactory.load("KafkaUtilsTest/producer-conf/external-arbitrary.conf");

    Properties directProps = KafkaUtils.createProducerProps(directConfig);
    Properties externalProps = KafkaUtils.createProducerProps(externalConfig);

    // less testing (types/values etc.) given the previous test.
    assertEquals("string", directProps.get("myString"));
    // see the .conf file for an important comment on object notation, if desired...
    assertEquals("none", externalProps.get("security.protocol"));
  }

  @Test
  public void testArbitraryProducerPropsWillNotOverwriteIdempotence() {
    Config listPropConfig = ConfigFactory.load("KafkaUtilsTest/producer-conf/idempotence.conf");
    Properties props = KafkaUtils.createProducerProps(listPropConfig);
    // tried to set idempotence to false via arbitrary props, we force it to be true
    assertThat(props.get("enable.idempotence").toString(), equalTo("true"));
  }

  @Test
  public void testInvalidArbitraryProps() {
    // "LIST" is the only invalid type for an arbitrary property... see comment in KafkaUtils
    Config listPropConfig = ConfigFactory.load("KafkaUtilsTest/list-arbitrary.conf");
    assertThrows(IllegalArgumentException.class, () -> KafkaUtils.createProducerProps(listPropConfig));
  }

  private static final String BASE_KAFKA =
      "kafka { bootstrapServers: \"localhost:9092\", maxRequestSize: 1048576, maxPollIntervalMs: 300000, consumerGroupId: \"test\" }\n";

  @Test
  public void testQuotedAndUnquotedDottedKeysProduceSameClientKey() {
    Config quoted = ConfigFactory.parseString(BASE_KAFKA + "kafka.producer { \"linger.ms\": 7 }");
    Config unquoted = ConfigFactory.parseString(BASE_KAFKA + "kafka.producer { linger.ms: 7 }");
    Config nestedObject = ConfigFactory.parseString(BASE_KAFKA + "kafka.producer { linger { ms: 7 } }");

    for (Config config : List.of(quoted, unquoted, nestedObject)) {
      Properties props = KafkaUtils.createProducerProps(config);
      assertEquals(7, props.get("linger.ms"));
      assertFalse(props.containsKey("\"linger.ms\""));
    }
  }

  @Test
  public void testQuotedKeyInsideNestedObject() {
    Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.producer { ssl { \"keystore.location\": \"/ks\" } }");
    Properties props = KafkaUtils.createProducerProps(config);
    assertEquals("/ks", props.get("ssl.keystore.location"));
    assertEquals(Set.of(), quotedKeys(props));
  }

  @Test
  public void testQuotedKeysForConsumer() {
    Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.consumer { \"fetch.min.bytes\": 1024 }");
    Properties props = KafkaUtils.createConsumerProps(config, "client-1");
    assertEquals(1024, props.get("fetch.min.bytes"));
    assertEquals(Set.of(), quotedKeys(props));
  }

  @Test
  public void testQuotedKeysForAdmin() throws Exception {
    try (MockedStatic<Admin> admin = Mockito.mockStatic(Admin.class)) {
      CreateTopicsResult result = Mockito.mock(CreateTopicsResult.class);
      Mockito.doReturn(Mockito.mock(KafkaFuture.class)).when(result).all();
      AdminClient adminClient = Mockito.mock(AdminClient.class);
      Mockito.doReturn(result).when(adminClient).createTopics(Mockito.any(), Mockito.any());
      ArgumentCaptor<Properties> captor = ArgumentCaptor.forClass(Properties.class);
      admin.when(() -> Admin.create(captor.capture())).thenReturn(adminClient);

      Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.admin { \"request.timeout.ms\": 1234 }");
      KafkaUtils.createEventTopic(config, "pipeline1", "run1");

      Properties captured = captor.getValue();
      assertEquals(1234, captured.get("request.timeout.ms"));
      assertEquals(Set.of(), quotedKeys(captured));
    }
  }

  @Test
  public void testConflictingQuotedAndUnquotedKeysThrow() {
    Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.producer { \"linger.ms\": 0, linger.ms: 5 }");
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> KafkaUtils.createProducerProps(config));
    assertTrue(e.getMessage(), e.getMessage().contains("linger.ms"));
  }

  @Test
  public void testAgreeingQuotedAndUnquotedKeysAreAccepted() {
    Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.producer { \"linger.ms\": 5, linger.ms: 5 }");
    assertEquals(5, KafkaUtils.createProducerProps(config).get("linger.ms"));
  }

  @Test
  public void testSubstitutedStringAndLiteralNumberAreNotAConflict() {
    Config config = ConfigFactory.parseString(BASE_KAFKA
        + "kafka.lingerFromEnv: \"5\"\nkafka.producer { \"linger.ms\": ${kafka.lingerFromEnv}, linger.ms: 5 }").resolve();
    assertEquals("5", String.valueOf(KafkaUtils.createProducerProps(config).get("linger.ms")));
  }

  private static Set<String> quotedKeys(Properties props) {
    return props.stringPropertyNames().stream().filter(k -> k.contains("\"")).collect(Collectors.toSet());
  }

  @Test
  public void testDocumentConsumerRejectsAutoCommit() {
    // The indexer commits destination-topic offsets on batch completion; auto-commit would commit them at poll time
    // (before indexing) and could skip documents on a crash. An override that re-enables it must fail fast rather than
    // silently undermine the design.
    Config autoCommitOn = ConfigFactory.parseString(
        "kafka { bootstrapServers: \"localhost:9092\", maxPollIntervalMs: 300000, consumerGroupId: \"test\", "
        + "consumer { enable.auto.commit: true } }");
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> KafkaUtils.createDocumentConsumer(autoCommitOn, "test-client"));
    assertTrue(e.getMessage().contains("enable.auto.commit"));
  }

  @Test
  public void testDocumentConsumerRejectsUnsetAutoCommitFromPropertyFile() {
    // kafka-clients defaults enable.auto.commit to true, so a consumerPropertiesPath that OMITS it would auto-commit at
    // poll just as surely as one that sets it true. An unset value must be rejected, not treated as safe.
    Config unsetInFile = ConfigFactory.load("KafkaUtilsTest/consumer-conf/external-no-auto-commit-setting.conf");
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> KafkaUtils.createDocumentConsumer(unsetInFile, "test-client"));
    assertTrue(e.getMessage().contains("enable.auto.commit"));
  }

  @Test
  public void testDocumentConsumerAllowsExplicitlyDisabledAutoCommit() {
    // Explicitly setting it to the required value must be accepted (constructing the consumer connects lazily, so this
    // does not require a running broker).
    Config autoCommitOff = ConfigFactory.parseString(
        "kafka { bootstrapServers: \"localhost:9092\", maxPollIntervalMs: 300000, consumerGroupId: \"test\", "
        + "consumer { enable.auto.commit: false } }");
    KafkaUtils.createDocumentConsumer(autoCommitOff, "test-client").close();
  }

  @Test
  public void testDocumentConsumerAllowsAutoCommitDisabledInPropertyFile() {
    // A consumerPropertiesPath that explicitly sets enable.auto.commit=false is accepted.
    Config disabledInFile = ConfigFactory.load("KafkaUtilsTest/consumer-conf/external.conf");
    KafkaUtils.createDocumentConsumer(disabledInFile, "test-client").close();
  }

  @Test
  public void testMaxPollRecordsDefaultsToOneWhenUnsetInPropertyFile() {
    // kafka-clients defaults max.poll.records to 500, so a property file that omits it would return several records per
    // poll, which Workers and Indexers cannot handle
    Config unsetInFile = ConfigFactory.parseString("kafka.consumerPropertiesPath: "
        + "\"classpath:KafkaUtilsTest/consumer-conf/consumer-no-max-poll-records.properties\"");
    Properties props = KafkaUtils.createConsumerProps(unsetInFile, "test-client");
    assertNull(props.get("max.poll.records"));

    KafkaUtils.requireOneRecordPerPoll(props);
    assertEquals("1", String.valueOf(props.get("max.poll.records")));
    assertEquals("1", String.valueOf(KafkaUtils.createEventConsumerProps(unsetInFile, "test-client")
        .get("max.poll.records")));
    KafkaUtils.createDocumentConsumer(unsetInFile, "test-client").close();
  }

  @Test
  public void testDocumentConsumerRejectsMaxPollRecordsOtherThanOne() {
    Config inFile = ConfigFactory.parseString("kafka.consumerPropertiesPath: "
        + "\"classpath:KafkaUtilsTest/consumer-conf/consumer-max-poll-records-5.properties\"");
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> KafkaUtils.createDocumentConsumer(inFile, "test-client"));
    assertTrue(e.getMessage().contains("max.poll.records"));
    assertThrows(IllegalArgumentException.class, () -> KafkaUtils.createIndexerDocumentConsumer(inFile, "test-client"));
    assertThrows(IllegalArgumentException.class, () -> KafkaUtils.createEventConsumerProps(inFile, "test-client"));

    Config inOverride = ConfigFactory.parseString(
        "kafka { bootstrapServers: \"localhost:9092\", maxPollIntervalMs: 300000, consumerGroupId: \"test\", "
        + "consumer { max.poll.records: 5 } }");
    assertThrows(IllegalArgumentException.class, () -> KafkaUtils.createDocumentConsumer(inOverride, "test-client"));
  }

  @Test
  public void testOffsetResetDefaultsToEarliestWhenUnsetInPropertyFile() {
    // kafka-clients defaults auto.offset.reset to latest, so a property file that omits it would make a new consumer
    // group skip the records already in its topic
    Config unsetInFile = ConfigFactory.parseString("kafka.consumerPropertiesPath: "
        + "\"classpath:KafkaUtilsTest/consumer-conf/consumer-no-offset-reset.properties\"");
    // createConsumerProps applies the default itself, so the KafkaConnector, which builds its consumer from these
    // properties directly, gets it as Workers do
    Properties props = KafkaUtils.createConsumerProps(unsetInFile, "test-client");
    assertEquals("earliest", props.get("auto.offset.reset"));
    assertTrue(offsetResetWarnings(props).isEmpty());
    // the Indexer's and the Runner's event consumers are built from the same properties
    assertEquals("earliest", KafkaUtils.createIndexerConsumerProps(unsetInFile, "test-client").get("auto.offset.reset"));
    assertEquals("earliest", KafkaUtils.createEventConsumerProps(unsetInFile, "test-client").get("auto.offset.reset"));
    KafkaUtils.createDocumentConsumer(unsetInFile, "test-client").close();
  }

  @Test
  public void testOffsetResetLatestInPropertyFileIsKeptWithAWarning() {
    Config latestInFile = ConfigFactory.parseString("kafka.consumerPropertiesPath: "
        + "\"classpath:KafkaUtilsTest/consumer-conf/consumer-offset-reset-latest.properties\"");
    Properties props = KafkaUtils.createConsumerProps(latestInFile, "test-client");

    List<String> warnings = offsetResetWarnings(props);
    assertEquals("latest", props.get("auto.offset.reset"));
    assertEquals(1, warnings.size());
    assertTrue(warnings.get(0).contains("auto.offset.reset is set to latest"));
  }

  @Test
  public void testOffsetResetOverrideIsKept() {
    // kafka.consumer is merged over the property file, and over Lucille's own default on the non-property-file path
    Config overriddenFile = ConfigFactory.parseString("kafka { consumerPropertiesPath: "
        + "\"classpath:KafkaUtilsTest/consumer-conf/consumer-no-offset-reset.properties\", "
        + "consumer { \"auto.offset.reset\": \"none\" } }");
    Properties props = KafkaUtils.createConsumerProps(overriddenFile, "test-client");
    assertTrue(offsetResetWarnings(props).isEmpty());
    assertEquals("none", props.get("auto.offset.reset"));

    Config overriddenInline = ConfigFactory.parseString(
        "kafka { bootstrapServers: \"localhost:9092\", maxPollIntervalMs: 300000, consumerGroupId: \"test\", "
        + "consumer { \"auto.offset.reset\": \"latest\" } }");
    props = KafkaUtils.createConsumerProps(overriddenInline, "test-client");
    assertEquals(1, offsetResetWarnings(props).size());
    assertEquals("latest", props.get("auto.offset.reset"));
  }

  @Test
  public void testOffsetResetEarliestIsNotWarnedAbout() {
    Config inline = ConfigFactory.parseString(
        "kafka { bootstrapServers: \"localhost:9092\", maxPollIntervalMs: 300000, consumerGroupId: \"test\" }");
    Properties props = KafkaUtils.createConsumerProps(inline, "test-client");
    assertTrue(offsetResetWarnings(props).isEmpty());
    assertEquals("earliest", props.get("auto.offset.reset"));
  }

  // Returns what KafkaUtils logs about the offset reset of the given properties when a document consumer is built from them.
  private static List<String> offsetResetWarnings(Properties props) {
    StoringAppender appender = new StoringAppender();
    appender.start();
    Logger logger = (Logger) LogManager.getLogger(KafkaUtils.class);
    logger.addAppender(appender);
    try {
      KafkaUtils.warnIfOffsetResetLatest(props);
    } finally {
      logger.removeAppender(appender);
    }
    return appender.getMessages();
  }

  @Test
  public void testToMessengerException() {
    // the Kafka error behind an ExecutionException is the cause; only a record too large is specific to the document
    MessengerException tooLarge = KafkaUtils.toMessengerException("Sending doc1", new ExecutionException(
        new org.apache.kafka.common.errors.RecordTooLargeException("too large")));
    assertTrue(tooLarge.isDocumentSpecific());
    assertTrue(tooLarge.getCause() instanceof org.apache.kafka.common.errors.RecordTooLargeException);
    assertTrue(tooLarge.getMessage(), tooLarge.getMessage().startsWith("Sending doc1 failed"));

    MessengerException timeout = KafkaUtils.toMessengerException("Sending doc1", new ExecutionException(
        new org.apache.kafka.common.errors.TimeoutException("timed out")));
    assertFalse(timeout.isDocumentSpecific());
    assertTrue(timeout.getCause() instanceof org.apache.kafka.common.errors.TimeoutException);
  }

  @Test
  public void testGetPollInterval() {
    assertEquals(Duration.ofMillis(2000), KafkaUtils.getPollInterval(ConfigFactory.empty()));
    assertEquals(Duration.ofMillis(150), KafkaUtils.getPollInterval(ConfigFactory.parseString("kafka.pollIntervalMs: 150")));
    assertThrows(IllegalArgumentException.class,
        () -> KafkaUtils.getPollInterval(ConfigFactory.parseString("kafka.pollIntervalMs: 0")));
  }

  @Test
  public void testWorkerFailTopicEnabled() {
    // Neither the fail-topic feature nor retry tracking is configured: no document can reach the fail topic.
    assertFalse(KafkaUtils.workerFailTopicEnabled(ConfigFactory.empty()));

    // The pipeline-processing failure path is enabled, so failed documents are routed to the fail topic.
    assertTrue(KafkaUtils.workerFailTopicEnabled(
        ConfigFactory.parseString("worker.sendFailedDocsToTopic: true")));

    // sendFailedDocsToTopic is explicitly off: disabled.
    assertFalse(KafkaUtils.workerFailTopicEnabled(
        ConfigFactory.parseString("worker.sendFailedDocsToTopic: false")));

    // Retry tracking is on; the retry-exceeded path always routes to the fail topic.
    assertTrue(KafkaUtils.workerFailTopicEnabled(
        ConfigFactory.parseString("worker.maxRetries: 2")));

    // Both configured.
    assertTrue(KafkaUtils.workerFailTopicEnabled(
        ConfigFactory.parseString("worker { sendFailedDocsToTopic: true, maxRetries: 2 }")));
  }

  @Test
  public void testIndexerFailTopicEnabled() {
    assertFalse(KafkaUtils.indexerFailTopicEnabled(ConfigFactory.empty()));
    assertTrue(KafkaUtils.indexerFailTopicEnabled(
        ConfigFactory.parseString("indexer.sendFailedDocsToTopic: true")));
    assertFalse(KafkaUtils.indexerFailTopicEnabled(
        ConfigFactory.parseString("indexer.sendFailedDocsToTopic: false")));
  }

  @Test
  public void testFailTopicName() {
    assertEquals("pipeline1_fail", KafkaUtils.getFailTopicName(ConfigFactory.empty(), "pipeline1"));
    assertEquals("tenant-a.dead_letter",
        KafkaUtils.getFailTopicName(ConfigFactory.parseString("kafka.failTopic: \"tenant-a.dead_letter\""), "pipeline1"));
  }

  @Test
  public void testInvalidFailTopicNameIsRejected() {
    // a fail topic is written to, never subscribed to, so it can't be a pattern
    for (String name : List.of("orders_.*_fail", "fail topic", "fail/topic", "")) {
      Config config = ConfigFactory.parseMap(Map.of("kafka.failTopic", name));
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> KafkaUtils.getFailTopicName(config, "pipeline1"));
      assertTrue(e.getMessage(), e.getMessage().contains("kafka.failTopic"));
    }

    Config tooLong = ConfigFactory.parseMap(Map.of("kafka.failTopic", "a".repeat(250)));
    assertThrows(IllegalArgumentException.class, () -> KafkaUtils.getFailTopicName(tooLong, "pipeline1"));
    assertEquals("a".repeat(249),
        KafkaUtils.getFailTopicName(ConfigFactory.parseMap(Map.of("kafka.failTopic", "a".repeat(249))), "pipeline1"));
  }

  @Test
  public void testFailTopicIsAKnownKafkaProperty() throws Exception {
    Config config = ConfigFactory.parseString("connectors: [], pipelines: [], indexer { type: \"Nop\" }\n"
        + BASE_KAFKA + "kafka.failTopic: \"dead_letter\"");
    assertTrue(ConfigValidator.validate(config).toString(), ConfigValidator.validate(config).isEmpty());
  }

  @Test
  public void testSourceTopicIsAlwaysALiteralName() {
    assertEquals("pipeline1_source", KafkaUtils.getSourceTopicName("pipeline1", ConfigFactory.empty()));
    // a dot is a literal dot, not a regex wildcard
    for (String name : List.of("orders_source", "orders.v1", "a.b-c_d")) {
      assertEquals(name, KafkaUtils.getSourceTopicName("pipeline1", ConfigFactory.parseMap(Map.of("kafka.sourceTopic", name))));
    }

    // what used to be subscribed as a regex is rejected, with a message naming the setting to move it to
    for (String name : List.of("orders_.*_source", "src[12]", "source topic", "")) {
      Config config = ConfigFactory.parseMap(Map.of("kafka.sourceTopic", name));
      IllegalArgumentException e =
          assertThrows(name, IllegalArgumentException.class, () -> KafkaUtils.getSourceTopicName("pipeline1", config));
      assertTrue(e.getMessage(), e.getMessage().contains("kafka.sourceTopic \"" + name + "\""));
      assertTrue(e.getMessage(), e.getMessage().contains("kafka.sourceTopicPattern"));
    }
  }

  @Test
  public void testSourceTopicPattern() {
    assertNull(KafkaUtils.getSourceTopicPattern(ConfigFactory.empty()));
    assertNull(KafkaUtils.getSourceTopicPattern(ConfigFactory.parseString("kafka.sourceTopic: \"orders_source\"")));
    assertEquals("orders_.*_source", KafkaUtils.getSourceTopicPattern(
        ConfigFactory.parseMap(Map.of("kafka.sourceTopicPattern", "orders_.*_source"))).pattern());
    // a pattern made only of topic name characters is still a pattern: the setting decides, not the characters
    assertTrue(KafkaUtils.getSourceTopicPattern(ConfigFactory.parseMap(Map.of("kafka.sourceTopicPattern", "orders.v1")))
        .matcher("ordersXv1").matches());

    for (String invalid : List.of("orders_[", "")) {
      Config config = ConfigFactory.parseMap(Map.of("kafka.sourceTopicPattern", invalid));
      IllegalArgumentException e =
          assertThrows(invalid, IllegalArgumentException.class, () -> KafkaUtils.getSourceTopicPattern(config));
      assertTrue(e.getMessage(), e.getMessage().contains("kafka.sourceTopicPattern"));
    }
  }

  @Test
  public void testSourceTopicPatternMustMatchSourceTopicWhenBothAreSet() {
    // a config shared by a Runner, which publishes to the topic, and WorkerIndexers, which read by the pattern
    Config matching = ConfigFactory.parseMap(Map.of("kafka.sourceTopic", "orders_us_source", "kafka.sourceTopicPattern", "orders_.*_source"));
    assertEquals("orders_.*_source", KafkaUtils.getSourceTopicPattern(matching).pattern());

    Config notMatching = ConfigFactory.parseMap(Map.of("kafka.sourceTopic", "invoices_source", "kafka.sourceTopicPattern", "orders_.*_source"));
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> KafkaUtils.getSourceTopicPattern(notMatching));
    assertTrue(e.getMessage(), e.getMessage().contains("kafka.sourceTopicPattern \"orders_.*_source\""));
    assertTrue(e.getMessage(), e.getMessage().contains("kafka.sourceTopic \"invoices_source\""));

    // a match of part of the name is not a match, as for a consumer's pattern subscription
    Config partial = ConfigFactory.parseMap(Map.of("kafka.sourceTopic", "orders_us_source", "kafka.sourceTopicPattern", "orders"));
    assertThrows(IllegalArgumentException.class, () -> KafkaUtils.getSourceTopicPattern(partial));

    // the topic is still validated when a pattern is set
    Config regexAsTopic = ConfigFactory.parseMap(Map.of("kafka.sourceTopic", "orders_.*", "kafka.sourceTopicPattern", "orders_.*"));
    assertThrows(IllegalArgumentException.class, () -> KafkaUtils.getSourceTopicPattern(regexAsTopic));
  }

  @Test
  public void testPublishedTopicMatchedBySourceTopicPatternIsAccepted() {
    // no pattern: nothing to check
    KafkaUtils.requireSourceTopicPatternMatchesPublishedTopic("pipeline1", ConfigFactory.empty());
    KafkaUtils.requireSourceTopicPatternMatchesPublishedTopic("pipeline1",
        ConfigFactory.parseMap(Map.of("kafka.sourceTopic", "orders_us_source")));

    // the default topic name, and a configured one, each covered by the pattern along with other topics
    KafkaUtils.requireSourceTopicPatternMatchesPublishedTopic("pipeline1",
        ConfigFactory.parseMap(Map.of("kafka.sourceTopicPattern", "pipeline\\d+_source")));
    KafkaUtils.requireSourceTopicPatternMatchesPublishedTopic("pipeline1",
        ConfigFactory.parseMap(Map.of("kafka.sourceTopic", "orders_us_source", "kafka.sourceTopicPattern", "orders_.*_source")));
  }

  @Test
  public void testPublishedTopicNotMatchedBySourceTopicPatternIsRejected() {
    // the Runner would publish to pipeline1_source, which a WorkerIndexer with this pattern never reads
    Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.sourceTopicPattern: \"orders_.*_source\"");
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> KafkaUtils.requireSourceTopicPatternMatchesPublishedTopic("pipeline1", config));
    assertTrue(e.getMessage(), e.getMessage().contains("\"orders_.*_source\""));
    assertTrue(e.getMessage(), e.getMessage().contains("\"pipeline1_source\""));

    // the publisher makes the check as it is initialized, before it creates the event topic or any client
    assertSame(IllegalArgumentException.class, assertThrows(RuntimeException.class,
        () -> new KafkaPublisherMessenger(config).initialize("run1", "pipeline1")).getClass());
  }

  @Test
  public void testSourceTopicPatternIsAKnownKafkaProperty() throws Exception {
    Config config = ConfigFactory.parseString("connectors: [], pipelines: [], indexer { type: \"Nop\" }\n"
        + BASE_KAFKA + "kafka.sourceTopicPattern: \"orders_.*_source\"");
    assertTrue(ConfigValidator.validate(config).toString(), ConfigValidator.validate(config).isEmpty());
  }

  @Test
  public void testPublisherRejectsAnInvalidSourceTopicAsItIsInitialized() {
    // rather than when the first document is sent
    Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.sourceTopic: \"orders_.*\"");
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> new KafkaPublisherMessenger(config).initialize("run1", "pipeline1"));
    assertTrue(e.getMessage(), e.getMessage().contains("kafka.sourceTopic \"orders_.*\""));
  }

  // The consumer a KafkaWorkerMessenger subscribed: by name, in subscription(), or by pattern.
  private static final class SubscriptionRecorder extends MockConsumer<String, KafkaDocument> {
    private Pattern pattern;

    private SubscriptionRecorder() {
      super(OffsetResetStrategy.EARLIEST);
    }

    @Override
    public synchronized void subscribe(Pattern pattern, ConsumerRebalanceListener listener) {
      this.pattern = pattern;
      super.subscribe(pattern, listener);
    }
  }

  private static void subscribeWorker(SubscriptionRecorder consumer, Map<String, String> settings) {
    Config config = ConfigFactory.parseMap(settings)
        .withFallback(ConfigFactory.parseString(BASE_KAFKA + "kafka.events: false"));
    new KafkaWorkerMessenger(config, "pipeline1", consumer);
  }

  @Test
  public void testADistributedWorkerSubscribesByNameOrPattern() {
    SubscriptionRecorder byDefaultName = new SubscriptionRecorder();
    subscribeWorker(byDefaultName, Map.of());
    assertEquals(Set.of("pipeline1_source"), byDefaultName.subscription());
    assertNull(byDefaultName.pattern);

    SubscriptionRecorder byName = new SubscriptionRecorder();
    subscribeWorker(byName, Map.of("kafka.sourceTopic", "orders.v1"));
    assertEquals(Set.of("orders.v1"), byName.subscription());
    assertNull(byName.pattern);

    SubscriptionRecorder byPattern = new SubscriptionRecorder();
    subscribeWorker(byPattern, Map.of("kafka.sourceTopicPattern", "orders_.*_source"));
    assertEquals("orders_.*_source", byPattern.pattern.pattern());
    assertTrue(byPattern.subscription().isEmpty());

    // a config shared with a Runner that publishes to orders_us_source
    SubscriptionRecorder both = new SubscriptionRecorder();
    subscribeWorker(both, Map.of("kafka.sourceTopic", "orders_us_source", "kafka.sourceTopicPattern", "orders_.*_source"));
    assertEquals("orders_.*_source", both.pattern.pattern());
    assertTrue(both.subscription().isEmpty());
  }

  @Test
  public void testADistributedWorkerRejectsAPatternMatchingItsDestTopic() {
    // the Worker writes to pipeline1_dest, so with this pattern it would read its own output
    SubscriptionRecorder consumer = new SubscriptionRecorder();
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> subscribeWorker(consumer, Map.of("kafka.sourceTopicPattern", "pipeline1_.*")));
    assertTrue(e.getMessage(), e.getMessage().contains("kafka.sourceTopicPattern \"pipeline1_.*\""));
    assertTrue(e.getMessage(), e.getMessage().contains("\"pipeline1_dest\""));
    assertTrue(consumer.closed());
  }

  @Test
  public void testAFailTopicCheckThatIsWaitingDoesNotBlockAnother() throws Exception {
    Config config = ConfigFactory.parseString(BASE_KAFKA);
    CountDownLatch waiting = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    // as a producer waiting max.block.ms for the metadata of a topic that is missing
    MockProducer<String, Document> slowProducer = new MockProducer<>() {
      @Override
      public List<PartitionInfo> partitionsFor(String topic) {
        waiting.countDown();
        try {
          release.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return List.of(new PartitionInfo(topic, 0, null, null, null));
      }
    };
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> slow = executor.submit(
          () -> KafkaUtils.requireFailTopic(slowProducer, "notBlocking_slow_fail", config, "worker.maxRetries"));
      assertTrue(waiting.await(5, TimeUnit.SECONDS));

      Future<?> other = executor.submit(
          () -> KafkaUtils.requireFailTopic(new CountingProducer(), "notBlocking_other_fail", config, "worker.maxRetries"));
      // fails with a TimeoutException if the first check holds a lock while it waits
      other.get(5, TimeUnit.SECONDS);
      assertFalse(slow.isDone());

      release.countDown();
      slow.get(5, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  // A producer whose fail topic lookup is counted, and fails while failure is set.
  private static final class CountingProducer extends MockProducer<String, Document> {
    private int lookups = 0;
    private KafkaException failure;

    @Override
    public synchronized List<PartitionInfo> partitionsFor(String topic) {
      lookups++;
      if (failure != null) {
        throw failure;
      }
      return List.of(new PartitionInfo(topic, 0, null, null, null));
    }
  }

  @Test
  public void testFailTopicIsCheckedOncePerJvm() {
    Config config = ConfigFactory.parseString(BASE_KAFKA);
    CountingProducer producer = new CountingProducer();
    // as two worker threads' messengers would
    KafkaUtils.requireFailTopic(producer, "checkedOnce_fail", config, "worker.maxRetries");
    KafkaUtils.requireFailTopic(producer, "checkedOnce_fail", config, "worker.maxRetries");
    assertEquals(1, producer.lookups);

    // another topic, and the same name on another cluster, are checked themselves
    KafkaUtils.requireFailTopic(producer, "checkedOnce_other_fail", config, "worker.maxRetries");
    Config otherCluster = ConfigFactory.parseString("kafka.bootstrapServers: \"elsewhere:9092\"");
    KafkaUtils.requireFailTopic(producer, "checkedOnce_fail", otherCluster, "worker.maxRetries");
    assertEquals(3, producer.lookups);
  }

  @Test
  public void testMissingFailTopicFailsWithAMessageNamingIt() {
    Config config = ConfigFactory.parseString(BASE_KAFKA);
    CountingProducer producer = new CountingProducer();
    producer.failure = new org.apache.kafka.common.errors.TimeoutException("Topic missing_fail not present in metadata after 60000 ms.");

    IllegalStateException e = assertThrows(IllegalStateException.class,
        () -> KafkaUtils.requireFailTopic(producer, "missing_fail", config, "worker.maxRetries"));
    assertTrue(e.getMessage(), e.getMessage().contains("\"missing_fail\""));
    assertTrue(e.getMessage(), e.getMessage().contains("worker.maxRetries"));
    assertTrue(e.getMessage(), e.getMessage().contains("kafka.failTopic"));
    assertSame(producer.failure, e.getCause());

    // a failed check is not remembered: once the topic exists, the next messenger finds it
    producer.failure = null;
    KafkaUtils.requireFailTopic(producer, "missing_fail", config, "worker.maxRetries");
    assertEquals(2, producer.lookups);
  }

  @Test
  public void testFailTopicCheckDoesNotClaimTheTopicIsMissing() {
    // the lookup also fails when the broker can't be reached or the client is not authorized, so the message says
    // what failed rather than that the topic was not found
    Config config = ConfigFactory.parseString(BASE_KAFKA);
    CountingProducer producer = new CountingProducer();
    producer.failure = new org.apache.kafka.common.errors.TopicAuthorizationException("Not authorized to access topics: [denied_fail]");

    IllegalStateException e = assertThrows(IllegalStateException.class,
        () -> KafkaUtils.requireFailTopic(producer, "denied_fail", config, "indexer.sendFailedDocsToTopic"));
    assertTrue(e.getMessage(), e.getMessage().startsWith("Could not confirm that the fail topic \"denied_fail\" exists"));
    assertTrue(e.getMessage(), e.getMessage().contains("TopicAuthorizationException: Not authorized to access topics"));
    assertFalse(e.getMessage(), e.getMessage().contains("could not be found"));
    assertSame(producer.failure, e.getCause());
  }

  @Test
  public void testCloseAfterFailedConstruction() {
    RuntimeException failure = new IllegalArgumentException("bad setting");
    boolean[] closed = {false};
    assertSame(failure, KafkaUtils.closeAfterFailedConstruction(failure, () -> closed[0] = true));
    assertTrue(closed[0]);
    assertEquals(0, failure.getSuppressed().length);

    // a failure to close does not replace what the constructor failed with
    Exception closeFailure = new IllegalStateException("close failed");
    assertSame(failure, KafkaUtils.closeAfterFailedConstruction(failure, () -> {
      throw closeFailure;
    }));
    assertSame(closeFailure, failure.getSuppressed()[0]);
  }

  @Test
  public void testAMessengerThatFailsToBeConstructedClosesItsConsumer() {
    // two settings a messenger only reads after it has its consumer: neither is a missing fail topic, and both used to
    // leave the consumer open
    for (String invalid : List.of("kafka.failTopic: \"fail topic\"", "kafka.onDeserializationError: \"bogus\"")) {
      Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.events: false\n" + invalid);

      MockConsumer<String, KafkaDocument> workerConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
      assertThrows(invalid, IllegalArgumentException.class, () -> new KafkaWorkerMessenger(config, "pipeline1", workerConsumer));
      assertTrue(invalid, workerConsumer.closed());

      MockConsumer<String, KafkaDocument> hybridConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
      assertThrows(invalid, IllegalArgumentException.class,
          () -> new HybridWorkerMessenger(config, "pipeline1", new LinkedBlockingQueue<>(), hybridConsumer));
      assertTrue(invalid, hybridConsumer.closed());

      MockConsumer<String, KafkaDocument> indexerConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
      assertThrows(invalid, IllegalArgumentException.class, () -> new KafkaIndexerMessenger(config, "pipeline1", indexerConsumer));
      assertTrue(invalid, indexerConsumer.closed());

    }

    // this one has no consumer; it must still throw what the setting failed with
    Config invalidFailTopic = ConfigFactory.parseString(BASE_KAFKA + "kafka.events: false\nkafka.failTopic: \"fail topic\"");
    assertThrows(IllegalArgumentException.class,
        () -> new HybridIndexerMessenger(invalidFailTopic, new LinkedBlockingQueue<>(), null, null, "pipeline1"));
  }

  @Test
  public void testWorkerFailTopicSettings() {
    assertEquals("worker.maxRetries", KafkaUtils.workerFailTopicSettings(ConfigFactory.parseString("worker.maxRetries: 2")));
    assertEquals("worker.sendFailedDocsToTopic",
        KafkaUtils.workerFailTopicSettings(ConfigFactory.parseString("worker.sendFailedDocsToTopic: true")));
    assertEquals("worker.maxRetries and worker.sendFailedDocsToTopic", KafkaUtils.workerFailTopicSettings(
        ConfigFactory.parseString("worker { sendFailedDocsToTopic: true, maxRetries: 2 }")));
  }

  @Test
  public void testSendToFailTopicRequiresTheFailTopicToBeEnabled() {
    assertThrows(IllegalStateException.class, () -> KafkaUtils.sendToFailTopic(null, "pipeline1", Document.create("doc1")));
  }

  @Test
  public void testAdminPropsUseSecurityProtocol() {
    Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.securityProtocol: \"SSL\"");
    assertEquals("SSL", KafkaUtils.createAdminProps(config).get("security.protocol"));

    Config noProtocol = ConfigFactory.parseString(BASE_KAFKA);
    assertFalse(KafkaUtils.createAdminProps(noProtocol).containsKey("security.protocol"));

    Config overridden = ConfigFactory.parseString(BASE_KAFKA + "kafka.securityProtocol: \"SSL\", kafka.admin { \"security.protocol\": \"SASL_SSL\" }");
    assertEquals("SASL_SSL", KafkaUtils.createAdminProps(overridden).get("security.protocol"));
  }

  @Test
  public void testEventTopicUsesBrokerDefaultReplication() {
    NewTopic topic = KafkaUtils.newEventTopic(ConfigFactory.parseString(BASE_KAFKA), "events");
    assertEquals("events", topic.name());
    assertEquals(1, topic.numPartitions());
    // -1 tells the broker to apply its default
    assertEquals(-1, topic.replicationFactor());
    assertNull(topic.configs());
  }

  @Test
  public void testEventTopicReplicationSettings() {
    Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.eventTopicReplicationFactor: 3, kafka.eventTopicMinInsyncReplicas: 2");
    NewTopic topic = KafkaUtils.newEventTopic(config, "events");
    assertEquals(1, topic.numPartitions());
    assertEquals(3, topic.replicationFactor());
    assertEquals(Map.of("min.insync.replicas", "2"), topic.configs());
  }

  @Test
  public void testIndexerHasItsOwnConsumerGroup() {
    Config config = ConfigFactory.parseString(BASE_KAFKA);
    String workersGroup = KafkaUtils.createConsumerProps(config, "client").getProperty("group.id");
    assertEquals(workersGroup + "-indexer", KafkaUtils.createIndexerConsumerProps(config, "client").getProperty("group.id"));

    // however the Workers' group was set
    Config overridden = ConfigFactory.parseString(BASE_KAFKA + "kafka.consumer { \"group.id\": \"other\" }");
    assertEquals("other-indexer", KafkaUtils.createIndexerConsumerProps(overridden, "client").getProperty("group.id"));
  }

  @Test
  public void testEventConsumerJoinsNoGroupAndCommitsNothing() {
    Config config = ConfigFactory.parseString(BASE_KAFKA + "kafka.consumer { \"group.id\": \"other\" }");
    Properties props = KafkaUtils.createEventConsumerProps(config, "client");
    assertFalse(props.containsKey("group.id"));
    assertEquals("false", props.get("enable.auto.commit"));
  }

  @Test
  public void testRevocationWaitDefaultsToNoWait() {
    Config config = ConfigFactory.parseString(REVOCATION_KAFKA + " }");
    assertEquals(Duration.ZERO, KafkaUtils.getRevocationWait(config));
  }

  @Test
  public void testRevocationWaitIsRead() {
    Config config = ConfigFactory.parseString(REVOCATION_KAFKA + ", revocationWaitMs: 45000 }");
    assertEquals(Duration.ofSeconds(45), KafkaUtils.getRevocationWait(config));
  }

  @Test
  public void testNegativeRevocationWaitIsRejected() {
    Config config = ConfigFactory.parseString(REVOCATION_KAFKA + ", revocationWaitMs: -1 }");
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> KafkaUtils.getRevocationWait(config));
    assertTrue(e.getMessage(), e.getMessage().contains("kafka.revocationWaitMs"));
  }

  @Test
  public void testRevocationWaitMustBeBelowTheMaxPollInterval() {
    Config equal = ConfigFactory.parseString(REVOCATION_KAFKA + ", revocationWaitMs: 300000 }");
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> KafkaUtils.getRevocationWait(equal));
    assertTrue(e.getMessage(), e.getMessage().contains("max.poll.interval.ms (300000)"));

    Config below = ConfigFactory.parseString(REVOCATION_KAFKA + ", revocationWaitMs: 299999 }");
    assertEquals(Duration.ofMillis(299999), KafkaUtils.getRevocationWait(below));
  }

  @Test
  public void testRevocationWaitIsCheckedAgainstAMaxPollIntervalSetInConsumerOverrides() {
    Config config = ConfigFactory.parseString(REVOCATION_KAFKA
        + ", revocationWaitMs: 45000, consumer { \"max.poll.interval.ms\": 30000 } }");
    assertThrows(IllegalArgumentException.class, () -> KafkaUtils.getRevocationWait(config));
  }

  @Test
  public void testRevocationWaitIsAcceptedByTheKafkaSpec() {
    Config config = ConfigFactory.parseString(REVOCATION_KAFKA + ", revocationWaitMs: 45000 }");
    KafkaUtils.SPEC.validate(config.getConfig("kafka"), "kafka");
  }

  @Test
  public void testDefaultApiTimeout() {
    Config byDefault = ConfigFactory.parseString(REVOCATION_KAFKA + " }");
    assertEquals(Duration.ofMinutes(1), KafkaUtils.getDefaultApiTimeout(byDefault));

    Config overridden = ConfigFactory.parseString(REVOCATION_KAFKA + ", consumer { \"default.api.timeout.ms\": 20000 } }");
    assertEquals(Duration.ofSeconds(20), KafkaUtils.getDefaultApiTimeout(overridden));
  }

  private static final String REVOCATION_KAFKA = "kafka { bootstrapServers: \"localhost:9092\", consumerGroupId: \"test\", "
      + "maxPollIntervalMs: 300000, maxRequestSize: 1048576";
}
