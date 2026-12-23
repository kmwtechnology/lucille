package com.kmwllc.lucille.message;

import com.fasterxml.jackson.core.type.TypeReference;
import com.kmwllc.lucille.core.ConfigUtils;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.EventFieldConfig;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.util.FileContentFetcher;
import com.kmwllc.lucille.core.KafkaDocument;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigUtil;
import com.typesafe.config.ConfigValue;
import com.typesafe.config.ConfigValueType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.CreateTopicsOptions;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utilities for interacting with Kafka: creating Kafka clients, determining Kafka topic names, etc.
 *
 *  s3 (Map, Optional) : If your property files are held in S3. See FileConnector for the appropriate arguments to provide.
 *  azure (Map, Optional) : If your property files are held in Azure. See FileConnector for the appropriate arguments to provide.
 *  gcp (Map, Optional) : If your property files are held in Google Cloud. See FileConnector for the appropriate arguments to provide.
 */
public class KafkaUtils {

  // Appended to the Workers' consumer group to name the standalone Indexer's
  static final String INDEXER_GROUP_SUFFIX = "-indexer";

  public static final Spec SPEC = SpecBuilder.withoutDefaults()
      .requiredString("bootstrapServers", "consumerGroupId")
      .requiredNumber("maxPollIntervalMs", "maxRequestSize")
      .optionalBoolean("events")
      .optionalString("documentSerializer", "documentDeserializer", "consumerPropertiesPath",
          "producerPropertiesPath", "adminPropertiesPath", "securityProtocol", "sourceTopic", "sourceTopicPattern",
          "eventTopic",
          "failTopic", "onDeserializationError")
      .optionalNumber("metadataMaxAgeMs", "pollIntervalMs", "revocationWaitMs", "maxConsecutiveDeserializationErrors",
          "eventTopicReplicationFactor", "eventTopicMinInsyncReplicas")
      .optionalParent("consumer", new TypeReference<Map<String, Object>>(){})
      .optionalParent("producer", new TypeReference<Map<String, Object>>(){})
      .optionalParent("admin", new TypeReference<Map<String, Object>>(){})
      // controls optional enrichment of lifecycle events with source-document fields; see EventFieldConfig
      .optionalParent("event", EventFieldConfig.SPEC).build();

  // A name made only of the characters Kafka allows in a topic name. Any other name can't be a topic.
  static final Pattern LITERAL_TOPIC_NAME = Pattern.compile("[a-zA-Z0-9._-]+");

  /** The setting that lets an Indexer send documents to the fail topic (see {@link #indexerFailTopicEnabled}). */
  static final String INDEXER_FAIL_TOPIC_SETTING = "indexer.sendFailedDocsToTopic";

  // The fail topics already found to exist, each with the cluster it is on, so that a topic is checked once per JVM
  // rather than once per worker thread. A concurrent set rather than a lock around the check: the check can wait on
  // the broker for max.block.ms, and must not hold up a messenger that is checking another topic.
  private static final Set<String> CONFIRMED_FAIL_TOPICS = ConcurrentHashMap.newKeySet();

  /** Default for <code>kafka.pollIntervalMs</code>: how long a consumer poll blocks waiting for records. */
  public static final int DEFAULT_POLL_INTERVAL_MS = 2000;
  private static final Logger log = LoggerFactory.getLogger(KafkaUtils.class);

  /**
   * Returns how long a Lucille Kafka consumer poll should block waiting for records: <code>kafka.pollIntervalMs</code>,
   * or {@link #DEFAULT_POLL_INTERVAL_MS} when unset. An idle Worker, Indexer, or Publisher waits this long per poll,
   * so it bounds shutdown latency, end-of-run detection, and how late an expired Indexer batch is flushed.
   *
   * @param config The Lucille config.
   * @return The poll timeout.
   * @throws IllegalArgumentException if <code>kafka.pollIntervalMs</code> is not positive.
   */
  public static Duration getPollInterval(Config config) {
    int pollIntervalMs = ConfigUtils.getIntOrDefault(config, "kafka.pollIntervalMs", DEFAULT_POLL_INTERVAL_MS);
    if (pollIntervalMs <= 0) {
      throw new IllegalArgumentException("kafka.pollIntervalMs must be positive, got " + pollIntervalMs);
    }
    return Duration.ofMillis(pollIntervalMs);
  }

  private static Properties loadExternalProps(String filename, Config config) {
    try (Reader propertiesReader = FileContentFetcher.getOneTimeReader(filename, StandardCharsets.UTF_8.name(), config)) {
      Properties consumerProps = new Properties();
      consumerProps.load(propertiesReader);
      return consumerProps;
    } catch (IOException e) {
      throw new IllegalStateException(String.format("Cannot load kafka property file %s.", filename));
    }
  }

  /**
   * Merges, into the provided <code>Properties</code>, the key-value pairs that are found in the given <code>config</code>
   * under the provided <code>keyPath</code>. If <code>config</code> has the <code>keyPath</code>, it should map to an object
   * with the arbitrary property mappings.
   *
   * <p>Kafka property names contain dots, and HOCON reads an unquoted dotted key (<code>linger.ms: 0</code>) as a nested
   * object (<code>linger { ms: 0 }</code>), while a quoted key (<code>"linger.ms": 0</code>) stays a single key whose
   * path expression keeps the quotes. Both forms, and any mix of them, are mapped to the plain dotted property name
   * the Kafka client expects. Keys are passed through as given; the Kafka client itself logs any it does not use.
   *
   * @param props Kafka properties.
   * @param config Kafka config.
   * @param keyPath A path in the kafka config ("kafka.consumer", for example) that contains additional, arbitrary properties.
   * @throws IllegalArgumentException if a value is a list, or if two spellings of one key (quoted and unquoted)
   * have different values.
   */
  private static void mergeConfigProps(Properties props, Config config, String keyPath) {
    if (!config.hasPath(keyPath)) {
      return;
    }

    Map<String, Object> merged = new HashMap<>();
    // entrySet() flattens nested objects into leaf paths and omits nulls, so each value is a scalar or a list.
    for (Entry<String, ConfigValue> entry : config.getConfig(keyPath).entrySet()) {
      String propKey = String.join(".", ConfigUtil.splitPath(entry.getKey()));
      ConfigValue value = entry.getValue();

      if (value.valueType() == ConfigValueType.LIST) {
        throw new IllegalArgumentException(String.format("Cannot use list for Kafka property (key %s)", propKey));
      }

      // compare as strings: a substitution or env var yields a String, a literal an Integer, and Kafka parses both
      Object previous = merged.putIfAbsent(propKey, value.unwrapped());
      if (previous != null && !String.valueOf(previous).equals(String.valueOf(value.unwrapped()))) {
        throw new IllegalArgumentException(String.format(
            "Kafka property %s is set twice under %s with different values (%s and %s); quoted and unquoted "
                + "spellings of a dotted key name the same property.", propKey, keyPath, previous, value.unwrapped()));
      }
    }

    props.putAll(merged);
  }

  /**
   * Returns <code>kafka.revocationWaitMs</code>: how long a WorkerIndexer's consumer waits, when partitions are revoked
   * from it, for its Indexer to finish the requests it has in flight for them. 0 when not set, which is no wait.
   *
   * @throws IllegalArgumentException if it is negative, or not less than the consumer's max.poll.interval.ms.
   */
  static Duration getRevocationWait(Config config) {
    if (!config.hasPath("kafka.revocationWaitMs")) {
      return Duration.ZERO;
    }
    long waitMs = config.getLong("kafka.revocationWaitMs");
    long maxPollIntervalMs = getMaxPollInterval(config).toMillis();
    if (waitMs < 0) {
      throw new IllegalArgumentException("Invalid kafka.revocationWaitMs " + waitMs + ": it can't be negative.");
    }
    if (waitMs >= maxPollIntervalMs) {
      throw new IllegalArgumentException("Invalid kafka.revocationWaitMs " + waitMs + ": it must be less than "
          + "max.poll.interval.ms (" + maxPollIntervalMs + "), since a consumer that waits that long in a rebalance is "
          + "removed from its group.");
    }
    return Duration.ofMillis(waitMs);
  }

  /**
   * Returns the max.poll.interval.ms the document consumer built from this config resolves to: from
   * <code>kafka.maxPollIntervalMs</code>, a <code>kafka.consumerPropertiesPath</code>, or a
   * <code>kafka.consumer.max.poll.interval.ms</code> override, else the kafka-clients default.
   */
  static Duration getMaxPollInterval(Config config) {
    return getConsumerSettingMs(config, ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG);
  }

  /**
   * Returns the default.api.timeout.ms the document consumer built from this config resolves to: from a
   * <code>kafka.consumerPropertiesPath</code> or a <code>kafka.consumer.default.api.timeout.ms</code> override, else the
   * kafka-clients default.
   */
  static Duration getDefaultApiTimeout(Config config) {
    return getConsumerSettingMs(config, ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG);
  }

  private static Duration getConsumerSettingMs(Config config, String setting) {
    Object value = createConsumerProps(config, "consumer-setting").get(setting);
    if (value == null) {
      value = ConsumerConfig.configDef().defaultValues().get(setting);
    }
    return Duration.ofMillis(Long.parseLong(value.toString().trim()));
  }

  //access set to public so KafkaConnector can create consumer props from config.
  // unit tests can also validate created properties without initializing a Consumer
  public static Properties createConsumerProps(Config config, String clientId) {
    Properties props;

    if (config.hasPath("kafka.consumerPropertiesPath")) {
      props = loadExternalProps(config.getString("kafka.consumerPropertiesPath"), config);
      props.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
      // applied before kafka.consumer is merged, as the default below is, so that an override there still wins
      defaultOffsetResetToEarliest(props);
    } else {
      props = new Properties();

      props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getString("kafka.bootstrapServers"));

      if (config.hasPath("kafka.securityProtocol")) {
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, config.getString("kafka.securityProtocol"));
      }

      props.put(ConsumerConfig.GROUP_ID_CONFIG, config.getString("kafka.consumerGroupId"));
      props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
      props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, config.getInt("kafka.maxPollIntervalMs"));
      props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
      props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
      props.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
      props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
      props.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, ConfigUtils.getOrDefault(config, "kafka.metadataMaxAgeMs", 30000));
    }

    mergeConfigProps(props, config, "kafka.consumer");
    return props;
  }

  /**
   * Creates a Kafka consumer for documents. This consumer will not commit offsets automatically. The consumer should commit offsets after the
   * document(s) returned by the poll has been processed.
   * @param config - A config object containing Kafka properties. These will be used to configure the consumer. The provided config object can be used to configure the following kafka consumer settings:
   *               - kafka.bootstrapServers - The bootstrap servers to use for connecting to Kafka.
   *               - kafka.securityProtocol - The security protocol to use when connecting to Kafka.
   *               - kafka.consumerGroupId - The consumer group id to use when subscribing to the topic.
   *               - kafka.maxPollIntervalMs - The maximum time in milliseconds allowed between polls before the consumer is evicted from its consumer group (also the rebalance timeout).
   *               - kafka.metadataMaxAgeMs - The maximum amount of time in milliseconds that the consumer will cache metadata about topics and partitions..
   *               - kafka.documentDeserializer - The deserializer class to use when deserializing documents. Defaults to KafkaDocumentDeserializer.
   *                 It must return {@link KafkaDocument} instances, which is how Workers and Indexers read a record's topic,
   *                 partition and offset, and must accept Lucille's native Document JSON, the format Workers publish to the
   *                 destination topic. Extend {@link KafkaDocumentDeserializer} or wrap its result.
   * @param clientId - The id that will be used by the consumer as the client id when communicating with Kafka.
   * @return A Kafka consumer for documents. Auto-commit must be disabled: offsets are committed by the caller once a
   *         batch has completed (at-least-once), not automatically at poll time. This method validates that
   *         {@code enable.auto.commit} resolves to {@code false} and throws {@link IllegalArgumentException} if it is
   *         enabled or left unset (kafka-clients defaults it to {@code true}). See {@link #requireAutoCommitDisabled}.
   */
  public static KafkaConsumer<String, KafkaDocument> createDocumentConsumer(Config config, String clientId) {
    return createDocumentConsumer(createConsumerProps(config, clientId), config);
  }

  /**
   * Creates a Kafka consumer for documents as {@link #createDocumentConsumer(Config, String)} does, in the standalone
   * Indexer's own consumer group, so that Workers joining or leaving their group don't rebalance the Indexer, and vice
   * versa.
   *
   * @param config - A config object containing Kafka properties.
   * @param clientId - The id that will be used by the consumer as the client id when communicating with Kafka.
   * @return A Kafka consumer for documents, in the Indexer's consumer group.
   */
  public static KafkaConsumer<String, KafkaDocument> createIndexerDocumentConsumer(Config config, String clientId) {
    return createDocumentConsumer(createIndexerConsumerProps(config, clientId), config);
  }

  // access set to package so unit tests can validate created properties without initializing a Consumer
  static Properties createIndexerConsumerProps(Config config, String clientId) {
    Properties props = createConsumerProps(config, clientId);
    // the Workers' group, wherever it was set: kafka.consumerGroupId, a property file or kafka.consumer
    String workersGroup = props.getProperty(ConsumerConfig.GROUP_ID_CONFIG);
    if (workersGroup != null) {
      props.put(ConsumerConfig.GROUP_ID_CONFIG, workersGroup + INDEXER_GROUP_SUFFIX);
    }
    return props;
  }

  private static KafkaConsumer<String, KafkaDocument> createDocumentConsumer(Properties consumerProps, Config config) {
    requireAutoCommitDisabled(consumerProps);
    requireOneRecordPerPoll(consumerProps);
    warnIfOffsetResetLatest(consumerProps);
    String deserializerClass = ConfigUtils.getStringOrDefault(config, "kafka.documentDeserializer", KafkaDocumentDeserializer.class.getName());
    consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, deserializerClass);
    return new KafkaConsumer<>(consumerProps);
  }

  /**
   * Sets {@code auto.offset.reset} to {@code earliest} on properties loaded from a {@code kafka.consumerPropertiesPath}
   * file that leaves it unset, so that a consumer group with no committed offset starts at the beginning of its topic
   * and processes the records already there. The non-property-file path sets it, but a file that omits it would
   * otherwise get the kafka-clients default of {@code latest}, and a new group would skip every record written before
   * it first polled. This applies to every consumer built from {@link #createConsumerProps}, the KafkaConnector's
   * included. A value that is set is kept.
   */
  private static void defaultOffsetResetToEarliest(Properties consumerProps) {
    consumerProps.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
  }

  /**
   * Logs a warning when a document consumer's {@code auto.offset.reset} resolves to {@code latest}, which is kept. Only
   * the Workers' and Indexers' consumers are checked: for them a skipped record is a document that is never processed
   * or indexed, whereas a KafkaConnector may be set to {@code latest} on purpose.
   */
  // access set to package so unit tests can check the warning without initializing a Consumer
  static void warnIfOffsetResetLatest(Properties consumerProps) {
    Object offsetReset = consumerProps.get(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG);
    if (offsetReset != null && "latest".equalsIgnoreCase(offsetReset.toString().trim())) {
      log.warn("{} is set to latest (in kafka.consumerPropertiesPath or kafka.consumer.{}). A consumer group with no "
          + "committed offset will start at the end of its topic and skip the records already there, and records "
          + "written to a new partition before the group notices it. Lucille's default is earliest.",
          ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, ConsumerConfig.AUTO_OFFSET_RESET_CONFIG);
    }
  }

  /**
   * Fails fast unless the document consumer has auto-commit explicitly disabled. The indexer commits destination-topic
   * offsets only once a batch has completed (at-least-once); auto-commit would instead commit at poll time, before the
   * documents are indexed, so a crash would skip them (at-most-once).
   *
   * <p> It is not enough to reject an explicit {@code true}: kafka-clients defaults {@code enable.auto.commit} to
   * {@code true} when it is unset, so an absent value is just as unsafe as an explicit {@code true}. The non-property-file
   * path sets it to {@code false} here, but a {@code kafka.consumerPropertiesPath} that omits it (or a
   * {@code kafka.consumer.enable.auto.commit} override) would otherwise auto-commit at poll. So this requires the
   * resolved value to be present and {@code false}.
   */
  private static void requireAutoCommitDisabled(Properties consumerProps) {
    Object autoCommit = consumerProps.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG);
    // Absent is unsafe: kafka-clients defaults enable.auto.commit to true. Require it to be present and explicitly false.
    if (autoCommit == null || Boolean.parseBoolean(autoCommit.toString().trim())) {
      throw new IllegalArgumentException(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG + " must be set to false for the "
          + "indexer's document consumer: offsets are committed on batch completion, and auto-commit would commit them "
          + "at poll time (before indexing), which could skip documents on a crash. It is "
          + (autoCommit == null ? "unset (kafka-clients defaults it to true)" : "set to " + autoCommit)
          + "; set " + ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG + "=false (e.g. in kafka.consumerPropertiesPath or via "
          + "kafka.consumer." + ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG + ").");
    }
  }

  /**
   * Sets {@code max.poll.records} to 1 if it is unset, and fails fast if it is set to anything else. Workers, Indexers
   * and the Runner's event consumer handle one record per poll (see {@link #validateAtMostOneRecord}) and commit, or
   * read, the whole poll at once, so a poll of several records would fail and could skip the rest of them. The
   * non-property-file path sets it to 1, but a {@code kafka.consumerPropertiesPath} that omits it would otherwise get
   * the kafka-clients default of 500.
   */
  // access set to package so unit tests can check the resolved value without initializing a Consumer
  static void requireOneRecordPerPoll(Properties consumerProps) {
    Object maxPollRecords = consumerProps.get(ConsumerConfig.MAX_POLL_RECORDS_CONFIG);
    if (maxPollRecords == null) {
      consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
    } else if (!"1".equals(maxPollRecords.toString().trim())) {
      throw new IllegalArgumentException(ConsumerConfig.MAX_POLL_RECORDS_CONFIG + " must be 1 or unset for Lucille's "
          + "document and event consumers, which handle one record per poll, but it is set to " + maxPollRecords
          + " (in kafka.consumerPropertiesPath or kafka.consumer." + ConsumerConfig.MAX_POLL_RECORDS_CONFIG + ").");
    }
  }

  /**
   * Creates a Kafka consumer for events. The consumer belongs to no consumer group and commits no offsets: it reads a
   * partition assigned to it directly, so that starting and ending a run doesn't rebalance the Workers and Indexers.
   *
   * @param config - A config object containing Kafka properties. These will be used to configure the consumer. The provided config
   *               should contain the following:
   *               - kafka.bootstrapServers - The bootstrap servers to use for connecting to Kafka.
   *               - kafka.securityProtocol - The security protocol to use when connecting to Kafka.
   *               - kafka.maxPollIntervalMs - The maximum time in milliseconds allowed between polls.
   *               - kafka.metadataMaxAgeMs - The maximum amount of time in milliseconds that the consumer will cache metadata for.
   * @param clientId - The id that will be used by the consumer as the client id when communicating with Kafka.
   * @return A Kafka consumer for events, which must be given its partition with {@code assign()}.
   */
  public static KafkaConsumer<String, String> createEventConsumer(Config config, String clientId) {
    return new KafkaConsumer<>(createEventConsumerProps(config, clientId));
  }

  // access set to package so unit tests can validate created properties without initializing a Consumer
  static Properties createEventConsumerProps(Config config, String clientId) {
    Properties consumerProps = createConsumerProps(config, clientId);
    consumerProps.remove(ConsumerConfig.GROUP_ID_CONFIG);
    consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    requireOneRecordPerPoll(consumerProps);
    consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    return consumerProps;
  }

  //access set to package so unit tests can validate created properties without initializing a Producer
  static Properties createProducerProps(Config config) {
    Properties producerProps;

    if (config.hasPath("kafka.producerPropertiesPath")) {
      producerProps = loadExternalProps(config.getString("kafka.producerPropertiesPath"), config);
    } else {
      producerProps = new Properties();

      producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getString("kafka.bootstrapServers"));

      if (config.hasPath("kafka.securityProtocol")) {
        producerProps.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, config.getString("kafka.securityProtocol"));
      }

      producerProps.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, config.getInt("kafka.maxRequestSize"));
      // buffer.memory controls the total bytes the producer's accumulator can hold across all
      // partitions. Use Kafka's default of 32MB (unchanged since 0.9.0.0 through at least 3.9.x)
      // as a floor, but allow it to grow if maxRequestSize exceeds that — otherwise a single
      // oversized record couldn't fit in the accumulator. Previously this was set equal to
      // maxRequestSize, which starved the buffer when maxRequestSize was configured to match
      // a broker's message size limit and left no room for async send batching.
      producerProps.put(ProducerConfig.BUFFER_MEMORY_CONFIG,
          Math.max(33_554_432L, config.getInt("kafka.maxRequestSize")));
      producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    }

    mergeConfigProps(producerProps, config, "kafka.producer");

    // The async publish path relies on per-partition ordering to ensure that multiple operations
    // on the same document (create, update, delete in streaming mode) are applied in the correct
    // sequence. Kafka guarantees this only when the idempotent producer is active — without it,
    // retries with max.in.flight > 1 can reorder records within a partition. Pin this explicitly
    // so it cannot be weakened by defaults changing in future kafka-clients versions.
    producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    return producerProps;
  }

  public static KafkaProducer<String, Document> createDocumentProducer(Config config) {
    Properties producerProps = createProducerProps(config);
    String serializerClass = ConfigUtils.getStringOrDefault(config, "kafka.documentSerializer", KafkaDocumentSerializer.class.getName());
    producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, serializerClass);
    return new KafkaProducer<>(producerProps);
  }

  public static KafkaProducer<String, String> createEventProducer(Config config) {
    if (config.hasPath("kafka.events") && !config.getBoolean("kafka.events")) {
      return null;
    }
    Properties producerProps = createProducerProps(config);
    producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    return new KafkaProducer<>(producerProps);
  }

  public static String getEventTopicName(Config config, String pipelineName, String runId) {
    if (config.hasPath("kafka.eventTopic")) {
      return config.getString("kafka.eventTopic");
    } else {
      return pipelineName + "_event_" + runId;
    }
  }

  public static String getSourceTopicName(String pipelineName, Config config) {
    String topicName;
    if (config.hasPath("kafka.sourceTopic")) {
      topicName = config.getString("kafka.sourceTopic");
      if (!LITERAL_TOPIC_NAME.matcher(topicName).matches()) {
        throw new IllegalArgumentException("Invalid kafka.sourceTopic \"" + topicName
            + "\": a topic name may contain only letters, digits, '.', '_' and '-'. kafka.sourceTopic is always the "
            + "name of one topic. To have a Worker or WorkerIndexer read every topic matching a regular expression, "
            + "set kafka.sourceTopicPattern instead.");
      }
    } else {
      // the pipeline name becomes part of the topic name, so it may contain only characters Kafka allows in one
      if (pipelineName == null) {
        throw new IllegalArgumentException("Pipeline name cannot be null when using it for a kafka topic name.");
      }
      if (pipelineName.matches("^[A-Za-z\\d\\._\\-]+$")) {
        topicName = pipelineName + "_source";
      } else {
        throw new IllegalArgumentException("Invalid characters in pipelineName: " + pipelineName);
      }

    }

    // make sure topicName does not exceed 249 characters, also limited by kafka
    if (topicName != null && topicName.length() > 249) {
      throw new IllegalArgumentException("Invalid topic name because it is too long (max 249 characters): " + topicName);
    }

    return topicName;
  }

  /**
   * Returns the regular expression in <code>kafka.sourceTopicPattern</code>, which a Worker or WorkerIndexer matches
   * against the cluster's topics to find the ones it reads, or null when the setting is absent and it reads the one
   * topic named by {@link #getSourceTopicName}.
   *
   * <p><code>kafka.sourceTopic</code> may be set as well, as in a config shared by a Runner, which publishes to that
   * topic, and Workers or WorkerIndexers, which read by the pattern. The pattern must then match the topic.
   *
   * @param config The Lucille config.
   * @return The compiled pattern, or null.
   * @throws IllegalArgumentException if the pattern is empty or not a valid regular expression, or if
   * <code>kafka.sourceTopic</code> is set as well and is invalid or is not matched by the pattern.
   */
  public static Pattern getSourceTopicPattern(Config config) {
    if (!config.hasPath("kafka.sourceTopicPattern")) {
      return null;
    }
    String patternString = config.getString("kafka.sourceTopicPattern");
    if (patternString.isEmpty()) {
      throw new IllegalArgumentException("Invalid kafka.sourceTopicPattern: it is empty.");
    }
    Pattern pattern;
    try {
      pattern = Pattern.compile(patternString);
    } catch (PatternSyntaxException e) {
      throw new IllegalArgumentException("Invalid kafka.sourceTopicPattern \"" + patternString
          + "\": it is not a valid regular expression (" + e.getDescription() + ").", e);
    }
    if (config.hasPath("kafka.sourceTopic")) {
      // the pipeline name is only used for the default name
      String topic = getSourceTopicName(null, config);
      if (!pattern.matcher(topic).matches()) {
        throw new IllegalArgumentException("kafka.sourceTopicPattern \"" + patternString + "\" does not match "
            + "kafka.sourceTopic \"" + topic + "\". When both are set, Workers and WorkerIndexers read the topics the "
            + "pattern matches, and those must include the topic kafka.sourceTopic names, which is the one a Runner "
            + "publishes to. Change the pattern to match the topic, or remove one of the two settings.");
      }
    }
    return pattern;
  }

  /**
   * Checks, for a Runner's publisher, that the topic it publishes to is one a Worker or WorkerIndexer running with the
   * same config would read. The publisher writes only to the topic returned by {@link #getSourceTopicName} and has no
   * use for <code>kafka.sourceTopicPattern</code>, but a Runner and its Workers or WorkerIndexers commonly share one
   * config. If that config's pattern does not match the published topic, they never read the published documents, and
   * the run waits for them until it times out with nothing naming the cause.
   *
   * @param pipelineName The name of the pipeline, which the default topic name is built from.
   * @param config The Lucille config.
   * @throws IllegalArgumentException if <code>kafka.sourceTopicPattern</code> is set and does not match the topic, or
   * either setting is invalid.
   */
  static void requireSourceTopicPatternMatchesPublishedTopic(String pipelineName, Config config) {
    Pattern pattern = getSourceTopicPattern(config);
    if (pattern == null) {
      return;
    }
    String topic = getSourceTopicName(pipelineName, config);
    if (!pattern.matcher(topic).matches()) {
      throw new IllegalArgumentException("kafka.sourceTopicPattern \"" + pattern.pattern() + "\" does not match the "
          + "source topic \"" + topic + "\" that this Runner publishes to, so a Worker or WorkerIndexer running with this "
          + "config would never read the published documents. Change the pattern to match the topic, set kafka.sourceTopic "
          + "to a topic the pattern matches, or remove kafka.sourceTopicPattern.");
    }
  }

  /**
   * Checks, for a distributed Worker, that <code>kafka.sourceTopicPattern</code> does not match the topic the Worker
   * writes processed documents to. If it did, the Worker would read its own output and process the same documents
   * without end. A WorkerIndexer passes documents to its Indexer in memory and needs no such check.
   *
   * @param pipelineName The name of the pipeline, which the destination topic's name is built from.
   * @param config The Lucille config.
   * @throws IllegalArgumentException if <code>kafka.sourceTopicPattern</code> is set and matches the destination topic,
   * or is invalid.
   */
  static void requireSourceTopicPatternExcludesDestTopic(String pipelineName, Config config) {
    Pattern pattern = getSourceTopicPattern(config);
    String destTopic = getDestTopicName(pipelineName);
    if (pattern != null && pattern.matcher(destTopic).matches()) {
      throw new IllegalArgumentException("kafka.sourceTopicPattern \"" + pattern.pattern() + "\" matches \"" + destTopic
          + "\", the topic this Worker writes processed documents to, so the Worker would read its own output. Change "
          + "the pattern so that it matches only source topics.");
    }
  }

  /**
   * Subscribes a Worker's or WorkerIndexer's consumer to its source: by pattern when
   * <code>kafka.sourceTopicPattern</code> is set (whether or not <code>kafka.sourceTopic</code> is, see
   * {@link #getSourceTopicPattern}), and otherwise by name to the one topic returned by {@link #getSourceTopicName}.
   * The two are separate settings, so nothing is inferred from the characters of a value, and a <code>.</code> in <code>kafka.sourceTopic</code> is
   * always a literal dot.
   *
   * <p>A consumer subscribed by pattern requests metadata for every topic in the cluster and keeps refreshing it,
   * which is a heavy load on the brokers of a cluster with many topics, so a name is the better choice when one topic
   * is enough.
   *
   * @param consumer The consumer to subscribe.
   * @param pipelineName The name of the pipeline, which the default topic name is built from.
   * @param config The Lucille config.
   * @param listener The rebalance listener, registered either way.
   * @throws IllegalArgumentException if either setting is invalid, or both are set and the pattern does not match the
   * topic.
   */
  static void subscribeToSource(Consumer<?, ?> consumer, String pipelineName, Config config,
      ConsumerRebalanceListener listener) {
    Pattern pattern = getSourceTopicPattern(config);
    if (pattern != null) {
      log.info("Subscribing to source topics by pattern {}.", pattern.pattern());
      consumer.subscribe(pattern, listener);
    } else {
      String topic = getSourceTopicName(pipelineName, config);
      log.info("Subscribing to source topic {} by name.", topic);
      consumer.subscribe(List.of(topic), listener);
    }
  }

  public static String getDestTopicName(String pipelineName) {
    return pipelineName + "_dest";
  }

  /**
   * Returns the name of the fail topic, which Workers and Indexers running the given pipeline send failed documents to:
   * <code>kafka.failTopic</code> when it is set, and otherwise <code>{pipelineName}_fail</code>.
   *
   * @param config The Lucille config.
   * @param pipelineName The name of the pipeline.
   * @return The fail topic name.
   * @throws IllegalArgumentException if <code>kafka.failTopic</code> is not a literal topic name: letters, digits,
   * <code>.</code>, <code>_</code> and <code>-</code> only, and at most 249 characters.
   */
  public static String getFailTopicName(Config config, String pipelineName) {
    if (!config.hasPath("kafka.failTopic")) {
      return pipelineName + "_fail";
    }
    String topicName = config.getString("kafka.failTopic");
    if (!LITERAL_TOPIC_NAME.matcher(topicName).matches()) {
      throw new IllegalArgumentException("Invalid kafka.failTopic \"" + topicName
          + "\": a topic name may contain only letters, digits, '.', '_' and '-'.");
    }
    if (topicName.length() > 249) {
      throw new IllegalArgumentException("Invalid kafka.failTopic because it is too long (max 249 characters): " + topicName);
    }
    return topicName;
  }

  /**
   * Whether a Worker running with the given config can send documents to the fail topic: when
   * worker.sendFailedDocsToTopic is set, or when worker.maxRetries is, since a document that exhausts its retries always
   * goes there. A messenger only needs a document producer for the fail topic in those cases.
   */
  public static boolean workerFailTopicEnabled(Config config) {
    return ConfigUtils.getBooleanOrDefault(config, "worker.sendFailedDocsToTopic", false) || config.hasPath("worker.maxRetries");
  }

  /**
   * Whether an Indexer running with the given config can send documents to the fail topic.
   */
  public static boolean indexerFailTopicEnabled(Config config) {
    return ConfigUtils.getBooleanOrDefault(config, INDEXER_FAIL_TOPIC_SETTING, false);
  }

  /**
   * The settings in the given config that let a Worker send documents to the fail topic (see
   * {@link #workerFailTopicEnabled}), for a message: "worker.maxRetries", "worker.sendFailedDocsToTopic", or both.
   */
  static String workerFailTopicSettings(Config config) {
    List<String> settings = new ArrayList<>();
    if (config.hasPath("worker.maxRetries")) {
      settings.add("worker.maxRetries");
    }
    if (ConfigUtils.getBooleanOrDefault(config, "worker.sendFailedDocsToTopic", false)) {
      settings.add("worker.sendFailedDocsToTopic");
    }
    return String.join(" and ", settings);
  }

  /**
   * Checks that the fail topic exists, so that a missing topic stops a Worker or Indexer when it starts rather than
   * when its first document fails, when that document would be written nowhere. Called by a messenger that may send to
   * the fail topic, as it is constructed.
   *
   * <p>The check asks the given producer for the topic's partitions, so it uses the connection, credentials and
   * permissions of the sends that follow, and needs no admin client. On a broker that creates topics automatically it
   * does what the first send would have done: the topic is created. On any other broker a missing topic fails the check
   * once the producer has waited <code>max.block.ms</code> (60 seconds unless configured) for its metadata.
   *
   * <p>A topic found to exist is not checked again in this JVM, so the worker threads of a pool rarely check it more
   * than once between them. No lock is held during the check, which can wait on the broker: messengers that start at
   * the same moment may each check the same topic, and a check that is waiting on one topic does not delay a messenger
   * checking another.
   *
   * @param producer The producer that will send to the fail topic.
   * @param failTopic The fail topic's name, from {@link #getFailTopicName}.
   * @param config The Lucille config.
   * @param enabledBy The settings that enabled the fail topic, for the message.
   * @throws IllegalStateException if the topic can't be confirmed to exist: it is missing, the broker can't be reached,
   * or this client is not allowed to use it. It names the topic, the underlying error, the settings that enabled the
   * topic and what to do.
   */
  static void requireFailTopic(Producer<?, ?> producer, String failTopic, Config config, String enabledBy) {
    // the same topic name on another cluster is another topic
    String cluster = ConfigUtils.getStringOrDefault(config, "kafka.producerPropertiesPath",
        ConfigUtils.getStringOrDefault(config, "kafka.bootstrapServers", ""));
    String key = cluster + "/" + failTopic;
    if (CONFIRMED_FAIL_TOPICS.contains(key)) {
      return;
    }
    try {
      producer.partitionsFor(failTopic);
    } catch (RuntimeException e) {
      // not catch (KafkaException): the verifier resolves catch types when it links this class, and a local run reads
      // SPEC from it without kafka-clients on the classpath (see KafkaIndependenceTest)
      if (!(e instanceof KafkaException)) {
        throw e;
      }
      // the lookup fails the same way for a topic that is missing (a timeout waiting for its metadata) as for a broker
      // that can't be reached, and differently when the client is not authorized, so the message does not pick one
      throw new IllegalStateException("Could not confirm that the fail topic \"" + failTopic + "\" exists ("
          + e.getClass().getSimpleName() + ": " + e.getMessage() + "). It is enabled by " + enabledBy
          + ", and without it a document that fails would be written nowhere. The topic may be missing, the broker may "
          + "be unreachable, or this client may not be permitted to use the topic. If it is missing, create it or set "
          + "kafka.failTopic to the name of an existing topic. Lucille does not create the fail topic; a broker with "
          + "auto.create.topics.enable=true does.", e);
    }
    CONFIRMED_FAIL_TOPICS.add(key);
    log.info("Fail topic {} exists.", failTopic);
  }

  /**
   * Closes a messenger whose constructor failed, and returns the failure for the constructor to throw. The caller of
   * a constructor that throws gets no messenger to close, so the Kafka clients built before the failure would
   * otherwise stay open. A failure to close is added to the given failure as a suppressed exception.
   *
   * <p>The messenger's <code>close()</code> runs on a partly built messenger, so it must allow for fields that were
   * never assigned.
   *
   * @param failure What the constructor failed with.
   * @param close The messenger's <code>close()</code>.
   * @return The given failure.
   */
  static RuntimeException closeAfterFailedConstruction(RuntimeException failure, AutoCloseable close) {
    try {
      close.close();
    } catch (Exception closeException) {
      failure.addSuppressed(closeException);
    }
    return failure;
  }

  /**
   * Sends the document to the given fail topic (see {@link #getFailTopicName}), blocking until the broker acknowledges
   * it so that the write is durable before the caller goes on to commit the document's offset.
   */
  static void sendToFailTopic(Producer<String, Document> producer, String failTopic, Document document)
      throws MessengerException {
    if (producer == null) {
      throw new IllegalStateException("Sending document " + document.getId() + " to the fail topic, which is not enabled");
    }
    ProducerRecord<String, Document> producerRecord =
        new ProducerRecord<>(failTopic, document.getId(), document);
    try {
      producer.send(producerRecord).get();
    } catch (ExecutionException e) {
      throw toMessengerException("Sending document " + document.getId() + " to the fail topic", e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new MessengerException("Sending document " + document.getId() + " to the fail topic was interrupted", e);
    }
  }

  /**
   * Logs that a record whose value deserialized to null, such as a tombstone with a null value, is being skipped.
   *
   * <p>Only the consumers of topics that other systems may write check for null values: the Workers' source topic
   * (written directly in streaming mode) and KafkaConnector's topic. The destination and event topics are written only
   * by Lucille, which never writes a null value, so their consumers (the Indexer and the Runner) do not check.
   */
  public static void logSkippedNullRecord(ConsumerRecord<?, ?> record) {
    log.warn("Skipping the Kafka record at {}-{}@{}: its value is null, so it holds no document.", record.topic(),
        record.partition(), record.offset());
  }

  public static void validateAtMostOneRecord(ConsumerRecords<?, ?> consumerRecords) {
    if (consumerRecords.count() > 1) {
      throw new IllegalStateException("Kafka poll returned more than 1 message but this shouldn't happen");
    }
  }

  // access set to package so unit tests can validate created properties without initializing an Admin
  static Properties createAdminProps(Config config) {
    Properties adminProps;
    if (config.hasPath("kafka.adminPropertiesPath")) {
      adminProps = loadExternalProps(config.getString("kafka.adminPropertiesPath"), config);
    } else {
      adminProps = new Properties();
      adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.getString("kafka.bootstrapServers"));

      if (config.hasPath("kafka.securityProtocol")) {
        adminProps.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, config.getString("kafka.securityProtocol"));
      }
    }

    mergeConfigProps(adminProps, config, "kafka.admin");
    return adminProps;
  }

  // The event topic takes the broker's default replication factor unless configured, since a cluster may reject a
  // replication factor lower than it requires, and a replication factor of 1 would not survive the loss of a broker.
  // access set to package so unit tests can validate the topic without creating it
  static NewTopic newEventTopic(Config config, String eventTopicName) {
    Optional<Short> replicationFactor = config.hasPath("kafka.eventTopicReplicationFactor")
        ? Optional.of((short) config.getInt("kafka.eventTopicReplicationFactor"))
        : Optional.empty();
    NewTopic eventTopic = new NewTopic(eventTopicName, Optional.of(1), replicationFactor);
    if (config.hasPath("kafka.eventTopicMinInsyncReplicas")) {
      eventTopic.configs(Map.of(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, config.getString("kafka.eventTopicMinInsyncReplicas")));
    }
    return eventTopic;
  }

  /**
   * Creates an event topic for the designated pipeline and runId.
   *
   * @return true if the topic was created; false if the topic already existed, so no action was taken;
   * any problem encountered in creating the topic, other than the topic already existing, will result
   * in an exception, not a false return value
   */
  public static boolean createEventTopic(Config config, String pipelineName, String runId)
      throws ExecutionException, InterruptedException {
    String eventTopicName = KafkaUtils.getEventTopicName(config, pipelineName, runId);

    // create the event topic explicitly so we can guarantee that it will have 1 partition
    // multiple partitions could lead to events being received out of order which
    // could mean that child creation events arrive after parent completion events, which could
    // interfere with the publisher's logic for determining when the run is complete

    try (Admin kafkaAdminClient = Admin.create(createAdminProps(config))) {
      NewTopic eventTopic = newEventTopic(config, eventTopicName);
      CreateTopicsResult result = kafkaAdminClient.createTopics(List.of(eventTopic), new CreateTopicsOptions());
      KafkaFuture<Void> future = result.all();
      future.get();
    } catch (ExecutionException e) {
      if (e.getCause() instanceof TopicExistsException) {
        log.warn("Event topic {} already exists.", eventTopicName);
        return false;
      }
      throw e;
    }

    return true;
  }
  /**
   * Wraps the failure of a producer send as a {@link MessengerException}, with the Kafka error behind the
   * ExecutionException as the cause. A RecordTooLargeException is marked as specific to the record: the broker
   * rejected this one record and the producer is fine for the next; every other error (timeout, authorization, broker
   * unavailable) is not.
   *
   * @param action What was being sent, for the message (e.g. "Sending document x for indexing").
   * @param e The exception thrown by waiting on the send's future.
   */
  public static MessengerException toMessengerException(String action, ExecutionException e) {
    Throwable cause = e.getCause() != null ? e.getCause() : e;
    return new MessengerException(action + " failed: " + cause, cause, cause instanceof RecordTooLargeException);
  }
}
