package com.kmwllc.lucille.core;

import static com.kmwllc.lucille.core.Document.ID_FIELD;
import static com.kmwllc.lucille.core.Document.RUNID_FIELD;

import com.codahale.metrics.Histogram;
import com.codahale.metrics.Meter;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SharedMetricRegistries;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.indexer.IndexerFactory;
import com.kmwllc.lucille.message.IndexerMessenger;
import com.kmwllc.lucille.message.KafkaConsumerMetrics;
import com.kmwllc.lucille.message.MessengerException;
import com.kmwllc.lucille.message.UndeserializableRecordException;
import com.kmwllc.lucille.util.FieldFilter;
import com.kmwllc.lucille.util.LogUtils;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigList;
import com.typesafe.config.ConfigValue;
import com.typesafe.config.ConfigValueType;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.slf4j.MDC.MDCCloseable;

/**
 * Indexes documents into a target destination.
 *
 * <p> An Indexer's configuration is the <code>indexer</code> block. It holds generic settings and, nested under a certain key,
 * configuration for the specific implementation. For example, <code>indexer.solr</code> holds configuration for a SolrIndexer,
 * <code>indexer.csv</code> holds configuration for a CsvIndexer, etc.
 *
 * <p> All implementations must declare a <code>public static Spec SPEC</code> defining the specific implementation's properties.
 * This Spec will be accessed reflectively in the super constructor, so the Indexer will not function without declaring a Spec.
 * The Config provided to <code>super()</code> will be validated against the Spec. The Indexer superclass will validate the
 * generic <code>indexer</code> configuration and the specific implementation configuration as well.
 * SPEC is looked up on the implementation class itself, not on its superclasses, so a class extending another Indexer must declare its own.
 *
 * <p> The <code>public static Spec SPEC</code> should <b>not</b> include the config key in your property names. For example, you
 * only write "url", not "solr.url", in a Spec for a SolrIndexer.
 *
 * <p> A {@link SpecBuilder#indexer()} does not include any default legal properties, as it is intended for use in specific Indexer
 * implementations.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>indexer.idOverrideField (String, Optional) : Name of a document field whose value will be used as the document's ID
 *   in the destination, overriding {@link com.kmwllc.lucille.core.Document#ID_FIELD}. The document's internal ID is not modified.
 *   Has no effect in Indexer implementations that do not interact with a search engine (e.x. CsvIndexer).</li>
 *   <li>indexer.indexOverrideField (String, Optional) : Name of a document field whose value will be used as the destination
 *   index, overriding the default index specified in the Indexer's configuration. Not supported by CsvIndexer or
 *   ElasticSearchIndexer classes.</li>
 *   <li>indexer.excludeFields (List&lt;String&gt;, Optional) : Fields to exclude from the document sent to the destination.</li>
 *   <li>indexer.includeFields (List&lt;String&gt;, Optional) : Only include these fields from the document when sending to the
 *   destination.</li>
 *   <li>indexer.batchSize (Integer, Optional) : Number of documents to accumulate before sending to the destination. Defaults to
 *   {@value #DEFAULT_BATCH_SIZE} or {@value #NO_BATCH_SIZE} if batchByteSize is set. If both are set, batches are flushed when
 *   either limit is reached.</li>
 *   <li>indexer.batchByteSize (Long, Optional) : Total size of documents accumulated before sending to the destination. Defaults to
 *   {@value #NO_BATCH_SIZE_BYTES}.</li>
 *   <li>indexer.batchTimeoutMs (Integer, Optional) : the number of milliseconds (since the previous add or flush) beyond which the batch
 *   will be considered as expired. Defaults to {@value #DEFAULT_BATCH_TIMEOUT}.</li>
 *   <li>indexer.deletionMarker (Map, Optional) : Marks documents for deletion by ID. <code>field</code> (String) is the
 *   document field to check, and <code>value</code> (String) the value of that field that marks a document for deletion.
 *   Both are required.</li>
 *   <li>indexer.deleteByQuery (Map, Optional) : Turns a document marked for deletion into a delete-by-query when it carries
 *   both of these fields. <code>fieldNameField</code> (String) is the document field holding the name of the destination
 *   field to match, and <code>valueField</code> (String) the document field holding the value to match. Both are
 *   required, and so is indexer.deletionMarker.</li>
 *   <li>indexer.maxRetries (Integer, Optional) : Maximum number of times to retry a failed batch before treating all documents
 *   in the batch as failures. Retries are disabled by default; set to a positive integer to opt in. A value of 0 or less
 *   is rejected as invalid — remove the parameter entirely to disable retries.</li>
 *   <li>indexer.retryWaitDurationMs (Integer, Optional) : Initial wait duration in milliseconds before the first retry.
 *   Subsequent retries use exponential backoff, doubling the wait on each attempt. Only allowed when maxRetries is also set.
 *   Defaults to {@value #DEFAULT_RETRY_INITIAL_WAIT_DURATION_MS}.</li>
 *   <li>indexer.retryMaxWaitDurationMs (Long, Optional) : Maximum wait duration in milliseconds between retries.
 *   Caps the exponential backoff so it does not grow unbounded. Only allowed when maxRetries is also set.
 *   Defaults to {@value #DEFAULT_RETRY_MAX_WAIT_DURATION_MS}.</li>
 *   <li>indexer.retryRandomizationFactor (Double, Optional) : Randomization factor applied to the wait duration
 *   to add jitter and prevent thundering-herd effects. A value of 0.5 means the actual wait will be between
 *   50% and 150% of the computed backoff. Set to 0.0 to disable jitter. Only allowed when maxRetries is also set.
 *   Defaults to {@value #DEFAULT_RETRY_RANDOMIZATION_FACTOR}.</li>
 *   <li>indexer.retryableStatusCodes (List&lt;Integer&gt;, Optional) : HTTP status codes that should trigger a retry when thrown
 *   as an {@link IndexerRetryableException}. Failures with status codes not in this list, or plain {@link IndexerException}
 *   failures, will not be retried. Include the sentinel value {@code -1} to also retry failures where no HTTP status code
 *   is available (e.g. network timeouts). When this parameter is omitted, the default {@code [429, 503, -1]} is used.
 *   An empty list is rejected as invalid configuration. Only allowed when maxRetries is also set.</li>
 *   <li>indexer.maxConcurrentBatches (Integer, Optional) : Maximum number of batches that may be in flight to the destination
 *   at once. Defaults to {@value #DEFAULT_MAX_CONCURRENT_BATCHES}, which sends each batch synchronously on the indexer thread.
 *   Values greater than 1 are only accepted by implementations whose {@link #supportsConcurrentSends()} returns true.
 *   With a Kafka messenger, kafka.maxPollIntervalMs must exceed about three times the slowest send, including
 *   retries (about two when this is 1), since the indexer does not poll while it waits and drains in-flight sends
 *   before rejoining a rebalance.</li>
 * </ul>
 */
public abstract class Indexer implements Runnable {

  public static final int DEFAULT_BATCH_SIZE = 100;
  public static final int NO_BATCH_SIZE = Integer.MAX_VALUE;
  public static final long NO_BATCH_SIZE_BYTES = Long.MAX_VALUE;
  public static final int DEFAULT_BATCH_TIMEOUT = 100;
  public static final int DEFAULT_RETRY_INITIAL_WAIT_DURATION_MS = 1000;
  public static final long DEFAULT_RETRY_MAX_WAIT_DURATION_MS = 30000;
  public static final double DEFAULT_RETRY_RANDOMIZATION_FACTOR = 0.5;
  public static final List<Integer> DEFAULT_RETRYABLE_STATUS_CODES = List.of(429, 503, IndexerRetryableException.UNKNOWN_STATUS_CODE);
  public static final int DEFAULT_MAX_CONCURRENT_BATCHES = 1;

  private static final Spec DELETION_MARKER_SPEC = SpecBuilder.withoutDefaults()
      .requiredString("field", "value").build();
  private static final Spec DELETE_BY_QUERY_SPEC = SpecBuilder.withoutDefaults()
      .requiredString("fieldNameField", "valueField").build();
  /**
   * The generic settings in the indexer block that are objects rather than scalars or lists. They are not an indexer's own
   * block, so config handling (validation and selection by nesting) must not mistake them for one.
   */
  public static final Set<String> GENERIC_BLOCKS = Set.of("deletionMarker", "deleteByQuery");

  private static final Logger log = LoggerFactory.getLogger(Indexer.class);
  private static final Logger docLogger = LoggerFactory.getLogger("com.kmwllc.lucille.core.DocLogger");
  private static final Logger failedDocLogger = LoggerFactory.getLogger("com.kmwllc.lucille.core.FailedDocuments");

  private final IndexerMessenger messenger;
  private final Batch batch;

  private volatile boolean running = true;

  private final int logSeconds;
  private final String metricsPrefix;

  private final Meter meter;
  private final Histogram histogram;

  private final String idOverrideField;
  private final String indexOverrideField;

  private final String deletionMarkerField;
  private final String deletionMarkerValue;
  private final String deleteByQueryFieldNameField;
  private final String deleteByQueryValueField;

  private final boolean sendFailedDocsToTopic;
  // Set when a copy to the fail topic fails for a reason other than the document itself, so the rest of the batch
  // skips the copy instead of waiting out the same failure once per document. Reset for each batch; indexer thread only.
  private boolean failTopicUnavailable;
  private final FieldFilter fieldFilter;

  private Instant lastLog = Instant.now();

  // A runID for a local (local / test) run. Null if not in one of those modes / started independently.
  private final String localRunId;

  private final boolean bypass;

  // Non-null only when indexer.maxRetries is configured; null means retries are disabled (the default).
  private final Retry retry;
  // The configured indexer.maxRetries, or 0 when retries are disabled.
  private final int maxRetries;
  // Empty when retries are disabled; otherwise the set of HTTP status codes (and -1 for no-status) that trigger a retry.
  private final List<Integer> retryableStatusCodes;

  // The maximum number of batches that may be in flight at once. 1 (the default) means synchronous sends.
  private final int maxConcurrentBatches;

  // Sends batches to the destination and accounts for them. See BatchDispatcher.
  private final BatchDispatcher dispatcher;

  public void terminate() {
    running = false;
    log.debug("terminate");
  }

  /**
   * Creates the base implementation of an Indexer from the given parameters and validates it. Runs validation on the common "indexer"
   * config as well as the specific implementation's config, as either are present.
   *
   * <p> All Indexer implementations should declare a <code>public static final Spec SPEC</code> that defines the implementation's
   * specific properties. For example, Elasticsearch needs <code>index</code>, <code>url</code>, etc.
   *
   * @param config The "indexer" block of Lucille's config, which holds the generic indexer settings and the specific
   *               implementation's nested block, like "solr" or "elasticsearch".
   * @param context What the framework provides to this Indexer apart from its config.
   */
  public Indexer(Config config, IndexerContext context) {
    // Validate the "indexer" entry and the specific implementation entry (using the spec) in the Config, if present.
    validateIndexerConfigs(config);

    this.messenger = context.messenger();
    this.bypass = context.bypass();
    this.logSeconds = context.logSeconds();
    this.idOverrideField = ConfigUtils.getStringOrDefault(config, "idOverrideField", null);
    this.indexOverrideField = ConfigUtils.getStringOrDefault(config, "indexOverrideField", null);
    boolean hasDeletionMarker = config.hasPath("deletionMarker");
    this.deletionMarkerField = hasDeletionMarker ? config.getString("deletionMarker.field") : null;
    this.deletionMarkerValue = hasDeletionMarker ? config.getString("deletionMarker.value") : null;
    boolean hasDeleteByQuery = config.hasPath("deleteByQuery");
    this.deleteByQueryFieldNameField = hasDeleteByQuery ? config.getString("deleteByQuery.fieldNameField") : null;
    this.deleteByQueryValueField = hasDeleteByQuery ? config.getString("deleteByQuery.valueField") : null;
    if (hasDeleteByQuery && !hasDeletionMarker) {
      // delete-by-query applies only to documents the marker selects, so without one it would be silently ignored
      throw new IllegalArgumentException("indexer.deleteByQuery requires indexer.deletionMarker to be set.");
    }

    int batchSize;
    long batchByteSize;

    if (config.hasPath("batchSize") || config.hasPath("batchByteSize")) {
      // when only one is set, the other is disabled so the configured one governs
      batchSize = ConfigUtils.getIntOrDefault(config, "batchSize", NO_BATCH_SIZE);
      batchByteSize = ConfigUtils.getLongOrDefault(config, "batchByteSize", NO_BATCH_SIZE_BYTES);
    } else {
      batchSize = DEFAULT_BATCH_SIZE;
      batchByteSize = NO_BATCH_SIZE_BYTES;
    }

    int batchTimeout = ConfigUtils.getIntOrDefault(config, "batchTimeoutMs", DEFAULT_BATCH_TIMEOUT);
    this.batch =
        (indexOverrideField == null)
            ? new SingleBatch(batchSize, batchByteSize, batchTimeout)
            : new MultiBatch(batchSize, batchByteSize, batchTimeout, indexOverrideField);
    MetricRegistry metrics = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);
    this.metricsPrefix = context.metricsPrefix();
    this.meter = metrics.meter(context.metricsPrefix() + ".indexer.docsIndexed");
    this.histogram = metrics.histogram(context.metricsPrefix() + ".indexer.batchTimeOverSize");
    this.localRunId = context.localRunId();

    this.fieldFilter = new FieldFilter(config);
    this.sendFailedDocsToTopic = ConfigUtils.getBooleanOrDefault(config, "sendFailedDocsToTopic", false);

    if (!config.hasPath("maxRetries")) {
      if (config.hasPath("retryWaitDurationMs") || config.hasPath("retryableStatusCodes")
          || config.hasPath("retryMaxWaitDurationMs") || config.hasPath("retryRandomizationFactor")) {
        throw new IllegalArgumentException(
            "indexer.retryWaitDurationMs, indexer.retryMaxWaitDurationMs, indexer.retryRandomizationFactor, "
                + "and indexer.retryableStatusCodes require indexer.maxRetries to be set.");
      }
      this.retry = null;
      this.maxRetries = 0;
      this.retryableStatusCodes = List.of();
    } else {
      this.maxRetries = config.getInt("maxRetries");
      if (maxRetries <= 0) {
        throw new IllegalArgumentException(
            "indexer.maxRetries must be greater than 0 when specified. Remove the parameter to disable retries.");
      }
      int retryInitialWaitDurationMs = ConfigUtils.getOrDefault(config, "retryWaitDurationMs", DEFAULT_RETRY_INITIAL_WAIT_DURATION_MS);
      long retryMaxWaitDurationMs = ConfigUtils.getLongOrDefault(config, "retryMaxWaitDurationMs", DEFAULT_RETRY_MAX_WAIT_DURATION_MS);
      double retryRandomizationFactor = ConfigUtils.getDoubleOrDefault(config, "retryRandomizationFactor", DEFAULT_RETRY_RANDOMIZATION_FACTOR);
      if (!config.hasPath("retryableStatusCodes")) {
        this.retryableStatusCodes = DEFAULT_RETRYABLE_STATUS_CODES;
      } else {
        this.retryableStatusCodes = config.getIntList("retryableStatusCodes");
        if (this.retryableStatusCodes.isEmpty()) {
          throw new IllegalArgumentException(
              "indexer.retryableStatusCodes must not be empty when specified. "
                  + "Remove the parameter to use the default, or provide at least one status code.");
        }
      }
      // The retried call is one attempt (see attemptSend); its result is whether that attempt left a retryable failure.
      this.retry = Retry.of("indexer-batch-retry", RetryConfig.<Boolean>custom()
          .maxAttempts(maxRetries + 1) // maxAttempts includes the initial attempt
          .intervalFunction(IntervalFunction.ofExponentialRandomBackoff(
              retryInitialWaitDurationMs, IntervalFunction.DEFAULT_MULTIPLIER,
              retryRandomizationFactor, retryMaxWaitDurationMs))
          // Retry if any per-document failure is retryable.
          .retryOnResult(Boolean::booleanValue)
          // A plain IndexerException (non-HTTP failure), or a status not in retryableStatusCodes, is not retried.
          .retryOnException(this::isRetryable)
          .build());
      this.retry.getEventPublisher().onRetry(event -> {
        Throwable lastThrowable = event.getLastThrowable();
        log.warn("Retrying batch send (attempt {}/{}), waiting {}ms: {}",
            event.getNumberOfRetryAttempts(), maxRetries,
            event.getWaitInterval().toMillis(),
            lastThrowable != null ? lastThrowable.getMessage() : "per-document retryable failures");
      });
    }

    this.maxConcurrentBatches = getMaxConcurrentBatches(config);
    if (maxConcurrentBatches < 1) {
      throw new IllegalArgumentException("indexer.maxConcurrentBatches must be at least 1.");
    }
    if (maxConcurrentBatches > 1 && !supportsConcurrentSends()) {
      throw new IllegalArgumentException(getClass().getName() + " does not support concurrent sends; "
          + "indexer.maxConcurrentBatches must be 1 or unset.");
    }
    if (maxConcurrentBatches > 1 && messenger != null && !messenger.commitsOnBatchCompletion()) {
      throw new IllegalArgumentException(messenger.getClass().getName() + " does not support concurrent batches "
          + "(it must commit its input on batch completion, not at poll); indexer.maxConcurrentBatches must be 1 or unset.");
    }

    // Processor is the dispatcher's BatchProcessor: it supplies the two steps the dispatcher schedules,
    // sendWithRetry (may run on a pool) and completeBatch (indexer thread, in dispatch order).
    this.dispatcher = maxConcurrentBatches == 1
        ? new SynchronousDispatcher(new Processor())
        : new ConcurrentDispatcher(maxConcurrentBatches, localRunId, new Processor(),
            this::destinationIds, this::isDeleteByQuery);

    // When a partition is about to be revoked in a rebalance, flush the open batch and drain in-flight batches so their
    // offsets are committed before the handoff — otherwise a clean rebalance re-delivers the documents still in the
    // open batch or in flight (duplicate indexing and FINISH events). The messenger invokes this on the indexer thread,
    // from within pollDocToIndex() or close(), so it is safe to touch the batch and dispatcher here: no dispatch or
    // drain is in progress when either is called.
    if (messenger != null) {
      messenger.setPreRevocationHook(this::flushAndDrain);
    }
  }

  // Flushes the open batch and drains every in-flight batch, so all polled-but-not-yet-completed documents complete
  // (events emitted, offsets committed) now rather than being re-delivered after a rebalance. Runs on the indexer
  // thread, from the messenger's partition-revocation callback. Never throws an Exception: a failure here must not break
  // the rebalance callback, and uncommitted work simply falls back to re-delivery. An Error is not caught: like an Error
  // from the run loop, it propagates (Kafka's rebalance callback invoker catches only Exception) and stops the indexer.
  private void flushAndDrain() {
    try {
      List<Document> remaining = batch.flush();
      if (!remaining.isEmpty()) {
        dispatcher.dispatch(remaining);
      }
      dispatcher.drain();
    } catch (Exception e) {
      log.error("Error flushing and draining on partition revocation; affected documents may be re-delivered.", e);
    }
  }

  // For tests: whether the concurrent send pool (if any) has fully terminated. True when sending synchronously, as
  // there is no pool to terminate.
  boolean sendPoolTerminated() {
    return !(dispatcher instanceof ConcurrentDispatcher concurrent) || concurrent.sendPoolTerminated();
  }

  /**
   * Returns the configured indexer.maxConcurrentBatches, or {@value #DEFAULT_MAX_CONCURRENT_BATCHES} when it is not set.
   */
  public static int getMaxConcurrentBatches(Config config) {
    // getInt, unlike ConfigUtils.getOrDefault, converts a string value such as an environment substitution.
    return ConfigUtils.getIntOrDefault(config, "maxConcurrentBatches", DEFAULT_MAX_CONCURRENT_BATCHES);
  }

  /**
   * Whether this Indexer's {@link #sendToIndex(PendingSend)} may be called from several threads at once. Implementations that
   * return true accept indexer.maxConcurrentBatches greater than 1 and so may have several sends in flight.
   *
   * <p> This is the premise the whole concurrent-send feature rests on. An implementation holds a single destination
   * client (created once in its constructor) and reuses it for every send; when sends run concurrently, that one client
   * is called from several threads at once. Returning true therefore asserts that the destination client is safe for
   * concurrent use. The Solr, OpenSearch, and Elasticsearch Java clients are documented as thread-safe; clients that are
   * not (or whose thread-safety is unknown) must leave this false. A thread-safe client must also allow enough
   * concurrent connections to carry the configured concurrency — see {@link com.kmwllc.lucille.util.AsyncConnectionPoolUtils}.
   *
   * <p> This is a distinct check from the messenger's {@code commitsOnBatchCompletion()}: this one is about the
   * destination <i>client</i>'s thread-safety, that one is about the messenger's <i>commit discipline</i>. Both must
   * hold for indexer.maxConcurrentBatches greater than 1 to be enabled.
   *
   * <p> Called from the Indexer constructor, so it must not depend on subclass state.
   *
   * @return true if this Indexer's sendToIndex (and its destination client) is safe to call concurrently; false (the
   *     default) otherwise.
   */
  protected boolean supportsConcurrentSends() {
    return false;
  }

  /**
   * Gets the key / parent name of this Indexer in a Config. For example, "elasticsearch" for ElasticsearchIndexer. Return null
   * if this Indexer does not take additional / specific configuration and, as such, has no config key.
   * @return the key / parent name of this Indexer in a Config.
   */
  protected abstract String getIndexerConfigKey();

  /**
   * The settings of the generic indexer block that this Indexer can't apply, which fail at startup if they are set. An
   * empty list counts as not set. Called during construction, so an implementation should return a constant.
   *
   * @return the names of the unsupported settings, such as "indexOverrideField". By default, none.
   */
  protected Set<String> getUnsupportedSettings() {
    return Set.of();
  }

  /**
   * Returns the key of this Indexer's block in the indexer block, as given by {@link #getIndexerConfigKey()}.
   */
  public final String getConfigKey() {
    return getIndexerConfigKey();
  }

  /**
   * Return true if connection to the destination search engine is valid and the relevant index or
   * collection exists; false otherwise. Always true in bypass mode, when the destination is not contacted.
   *
   * @return Whether this Indexer has a valid connection to its destination.
   */
  public final boolean validateConnection() {
    return bypass || checkConnection();
  }

  /**
   * Return true if connection to the destination search engine is valid and the relevant index or
   * collection exists; false otherwise. Not called in bypass mode.
   *
   * @return Whether this Indexer has a valid connection to its destination.
   */
  protected abstract boolean checkConnection();

  /**
   * Send documents to the destination search engine. Implementations should use a single call to the batch API provided
   * by the search engine client, if available, as opposed to sending each document individually.
   *
   * <p> The documents to send are {@link PendingSend#documents()}. On the first attempt for a batch that is the whole
   * batch. If retries are configured (indexer.maxRetries), a retry calls this method again with only the documents that
   * are still pending, in their original order: those the previous attempt reported with a retryable failure or as
   * {@link IndexerFailure#notSent(Document) not sent}. A document that was applied, or that failed with a cause that is
   * not retryable, is not sent again. Any attempt, the first included, also lacks the documents whose input this
   * indexer may no longer own (see {@link IndexerMessenger#ownsInput}): those are never sent.
   *
   * <p> The contract:
   * <ol>
   *   <li>A document that is not in the returned list counts as applied. That includes a document the Indexer collapsed
   *   into a later operation on the same id.</li>
   *   <li>Each returned failure must hold an instance from {@link PendingSend#documents()}, and each instance may be
   *   reported only once. A failure that breaks either rule can't be matched to a document, so no retry is made and
   *   every document in this send without a failure of its own is failed.</li>
   *   <li>Throw only when nothing in this call was applied, or when that can't be known. An Indexer that applied part of
   *   the send before an error returns per-document failures instead, because a call that throws tells the base class
   *   nothing about its documents: after a throw, all of them are still pending.</li>
   *   <li>Use an {@link IndexerRetryableException} as the cause of a failure that may be transient. If any returned
   *   failure has a status code in indexer.retryableStatusCodes and attempts remain, another attempt is made. Use an
   *   {@link IndexerException} for a permanent failure.</li>
   *   <li>An Indexer that stops part-way on purpose, because a later document must not be sent before an earlier one
   *   that will be retried, reports the documents it held back with {@link IndexerFailure#notSent(Document)}. They stay
   *   pending. A not-sent document does not cause a retry by itself, and if no further attempt is made it is reported as
   *   failed without having been sent. So hold documents back only behind a failure that causes a retry: one for which
   *   {@link #isRetryable(Throwable)} is true, in a send for which {@link PendingSend#isFinal()} is false. A cause that
   *   is an {@link IndexerRetryableException} is not enough, because its status code may not be in
   *   indexer.retryableStatusCodes (500 is not, by default). After any other failure, and on the final attempt, send
   *   the remaining documents.</li>
   * </ol>
   *
   * <p> A retry can send a document after a later document from the same batch has been applied. An Indexer for a
   * destination where that order matters (for example, one that runs a delete-by-query that must not remove later
   * uploads) must hold the later documents back as described above.
   *
   * <p> If the destination applied a write but the response was lost (for example, a timeout), the write is not known to
   * have been applied and is sent again.
   *
   * <p> An Indexer that delegates only part of a send to another sendToIndex uses
   * {@link PendingSend#withDocuments(List)}, not {@link PendingSend#of(List)}; see there for why.
   *
   * <p> Not called in bypass mode.
   *
   * @param send The documents to send to the destination, and which attempt this is.
   * @return The documents from this send that were not applied, each with the Exception describing its failure, or an
   *     empty list if all were applied or if per-document failure tracking is not supported. Does not return null.
   * @throws IndexerException for errors that prevent the entire send from being attempted. Throw an
   *     {@link IndexerRetryableException} when the failure may be transient (for example a transport error), so the
   *     configured retry policy applies to it.
   */
  protected abstract List<IndexerFailure> sendToIndex(PendingSend send) throws IndexerException;

  /**
   * Close the client or connection to the destination search engine. This is also called on an Indexer constructed
   * only to validate a config. Lucille constructs that Indexer in bypass mode, in which an implementation should not
   * create its client (see {@link #isBypass()}), so the client may be null here.
   */
  public abstract void closeConnection();

  private void close() {
    // The dispatcher is closed before the messenger. A Kafka messenger's close() can run the pre-revocation hook
    // (flushAndDrain), which dispatches and drains. On a normal stop run() has already flushed and drained, so the hook
    // finds nothing to do. After an abnormal exit (an Error), the dispatcher's close() has interrupted the in-flight
    // sends but still lists their batches as in flight, so the hook's drain completes them: their documents get FAIL
    // events and their offsets are committed, like any batch whose send threw. Only the open batch (its dispatch is
    // rejected by the shut-down pool and logged) and the batch whose completion threw the Error are left uncommitted,
    // to be re-delivered.
    // TODO: consider having ConcurrentDispatcher.close() drop its in-flight state after shutdownNow(), so that on an
    // Error exit every in-flight batch is re-delivered rather than failed and committed.
    dispatcher.close();
    if (messenger != null) {
      try {
        messenger.close();
      } catch (Exception e) {
        log.error("Error closing messenger", e);
      }
    }
    closeConnection();
  }

  @Override
  public void run() {
    if (localRunId == null) {
      MDC.pushByKey(RUNID_FIELD, "UNKNOWN");
    } else {
      MDC.pushByKey(RUNID_FIELD, localRunId);
    }

    try {
      while (running) {
        checkForDoc();
      }
      sendToIndexWithAccounting(batch.flush()); // handle final batch
      dispatcher.drain();
    } finally {
      MDC.popByKey(RUNID_FIELD);
      close();
    }
  }

  /**
   * Runs the Indexer, having it check for documents a certain number of times.
   *
   * @param iterations The number of times to check for a document.
   */
  public void run(int iterations) {
    try {
      for (int i = 0; i < iterations; i++) {
        checkForDoc();
      }
      sendToIndexWithAccounting(batch.flush()); // handle final batch
      dispatcher.drain();
    } finally {
      close();
    }
  }

  private void checkForDoc() {
    Document doc;
    try {
      // blocking poll with a timeout which we assume to be in the range of
      // several milliseconds to several seconds
      doc = messenger.pollDocToIndex();
    } catch (UndeserializableRecordException e) {
      // already logged in full by the messenger
      log.error("Indexer stopping: {}", e.getMessage());
      terminate();
      return;
    } catch (Exception e) {
      log.info("Indexer interrupted ", e);
      terminate();
      return;
    }

    if (doc == null) {
      sendToIndexWithAccounting(batch.flushIfExpired());
    } else {
      if (docLogger.isInfoEnabled()) {
        try (MDCCloseable docIdMDC = MDC.putCloseable(ID_FIELD, doc.getId())) {
          docLogger.info("Indexer polled doc {}, added to batch.", doc.getId());
        }
      }
      sendToIndexWithAccounting(batch.add(doc));
    }
  }

  private void sendToIndexWithAccounting(List<Document> batchedDocs) {
    if (ChronoUnit.SECONDS.between(lastLog, Instant.now()) > logSeconds) {
      // The Kafka summary is empty unless this is the standalone Indexer, whose metrics prefix is the pipeline name its
      // messenger registers its poll and commit metrics under.
      log.info(
          (String.format(
              "%d docs indexed. One minute rate: %.2f docs/sec. Mean backend latency: %.2f ms/doc. ",
              meter.getCount(),
              meter.getOneMinuteRate(),
              histogram.getSnapshot().getMean() / 1000000)
              + KafkaConsumerMetrics.indexerSummary(metricsPrefix)).trim());
      lastLog = Instant.now();
    }

    // Both completeFinishedBatches() and dispatch() can block this thread (committing finished batches' offsets or a
    // Hybrid-queue put; sending the batch synchronously, or waiting for a free concurrency slot). No document can be
    // added to the batch during that time, so delay the batch's expiry by the whole blocked span — otherwise the next
    // add would see an "expired" batch and flush a partly filled one, often as a single-document bulk. This holds even
    // when there is no new batch to dispatch, since completeFinishedBatches() alone can block.
    long blockedStartNanos = System.nanoTime();

    // Account for any concurrent batches that have finished sending (a no-op for synchronous dispatch).
    dispatcher.completeFinishedBatches();

    if (!batchedDocs.isEmpty()) {
      dispatcher.dispatch(batchedDocs);
    }

    batch.delayExpirationBy((System.nanoTime() - blockedStartNanos) / 1_000_000);
  }

  /**
   * Sends the batch to the destination, applying the retry policy. Never throws: any Throwable is captured in the
   * returned {@link SendOutcome} so that {@link #completeBatch} can handle it.
   */
  private SendOutcome sendWithRetry(List<Document> batchedDocs) {
    if (bypass) {
      return new SendOutcome(List.of(), null, 0);
    }
    long start = System.nanoTime();
    // The state of this batch across its attempts. Local to this call, so concurrent batches never share it.
    SendProgress progress = new SendProgress(batchedDocs);
    try {
      // Each attempt sends only the documents still pending. When retries are configured, another attempt is made if
      // this one left a retryable per-document failure or threw a retryable exception. When retries are exhausted the
      // loop ends normally, and the per-document detail is preserved for the FAIL event path in completeBatch.
      if (retry != null) {
        Retry.decorateCheckedSupplier(retry, () -> attemptSend(progress)).get();
      } else {
        attemptSend(progress);
      }
      return outcome(progress, progress.failures(), null, start);
    } catch (Exception e) {
      // The last attempt threw (an exception that is not retryable, or retries are exhausted). If an earlier attempt
      // resolved some documents, only the pending ones fail. Otherwise every document that was sent fails, through the
      // error path.
      if (progress.anyResolved()) {
        return outcome(progress, progress.failuresWithPendingFailedBy(e), null, start);
      }
      return outcome(progress, null, e, start);
    } catch (Throwable t) {
      return outcome(progress, null, t, start);
    }
  }

  // The outcome of a send that has ended, with the documents the ownership check left out of it. If it left out every
  // document, nothing was sent and the batch is not sent as a whole.
  private static SendOutcome outcome(SendProgress progress, List<IndexerFailure> failures, Throwable error, long startNanos) {
    long elapsedNanos = System.nanoTime() - startNanos;
    List<Document> notOwned = progress.notOwned();
    if (notOwned.size() == progress.batchSize()) {
      return SendOutcome.inputNotOwned(elapsedNanos);
    }
    return new SendOutcome(failures, error, elapsedNanos, notOwned);
  }

  // One send attempt, of the pending documents whose input the messenger confirms this indexer still owns. Every
  // document of the batch is checked before each attempt, retries included, since a send blocked or retrying past the
  // consumer's poll deadline means the consumer has been evicted and its partitions may be written by a new owner;
  // sending then could overwrite the new owner's later writes, or restore a document it has since deleted. A request
  // already on the wire cannot be recalled.
  //
  // The check is per document: one that fails it is left out of this attempt and every later one, and the rest of the
  // batch is still sent. Refusing the whole batch instead would keep refusing batches for as long as one stale document
  // is in them: a document whose partition was rewound stays in the open batch, the documents polled again after the
  // rewind join it there, and refusing those rewinds the partition again (LC-1138).
  //
  // Returns whether another attempt is wanted. No attempt is made, and none is wanted, once no owned document is pending.
  private boolean attemptSend(SendProgress progress) throws Exception {
    if (messenger != null) {
      progress.leaveOutNotOwned(messenger::ownsInput);
    }
    if (!progress.hasPending()) {
      return false;
    }
    PendingSend send = progress.nextSend();
    return progress.recordAttemptResult(send, sendToIndex(send));
  }

  /**
   * What the Indexer knows about one batch's documents across the attempts to send it. Created for one sendWithRetry
   * call, and used by one thread. {@link PendingSend} is what the subclass sees for one attempt; this is what the base
   * class remembers between attempts.
   *
   * <p>Each attempt: {@link #leaveOutNotOwned} drops the documents whose input is no longer owned, {@link #nextSend()}
   * builds the PendingSend from the pending documents, the subclass's sendToIndex returns failures, and
   * {@link #recordAttemptResult} updates this from them. When no attempt follows,
   * {@link #failures()} produces the batch's failures, or {@link #failuresWithPendingFailedBy} if the last attempt threw.
   * An attempt that throws never reaches recordAttemptResult, so it changes nothing: every document of its send stays
   * pending.
   *
   * <p>A document is in one of four states, tracked by identity:
   * <ul>
   *   <li>not owned: the ownership check failed for it before an attempt. It is never sent again and has no result:
   *   whatever an earlier attempt did with it (applied it, failed it, left it pending) is dropped, so that it gets no
   *   event and is not marked complete, and its input is delivered again. It stays not owned even if a later check
   *   would pass.</li>
   *   <li>applied: an attempt did not report it. It leaves pending and is never sent again.</li>
   *   <li>permanently failed: an attempt reported a cause that is not retryable. It leaves pending, and is reported at
   *   the end. Failures accumulate in {@code permanent} across attempts.</li>
   *   <li>pending: reported with a retryable cause, or as not sent. It is in the next attempt. {@code latest} holds the
   *   failure from the most recent attempt only. The pending list only shrinks.</li>
   * </ul>
   *
   * <p>One exception: an attempt that reports a failure that can't be matched to a document of its send is the last
   * attempt, and the documents it did not report are failed, not applied (see {@code unmatched}).
   */
  private final class SendProgress {

    private final List<Document> batchedDocs;
    // Documents still to send, in batch order.
    private List<Document> pending;
    // Failures that are never retried, by document.
    private final Map<Document, IndexerFailure> permanent = new IdentityHashMap<>();
    // The failure that kept each pending document pending in the latest attempt that returned: retryable or not-sent.
    private Map<Document, IndexerFailure> latest = new IdentityHashMap<>();
    // The first failure that could not be matched to a document of its send, if any. It ends the retries and fails
    // the documents of that send that it did not report (unreportedWithUnmatched). Documents resolved by an earlier
    // attempt were not in that send and keep their results.
    private IndexerFailure unmatched = null;
    private Set<Document> unreportedWithUnmatched = Set.of();
    // Documents the ownership check has left out, which only grows.
    private final Set<Document> notOwned = Collections.newSetFromMap(new IdentityHashMap<>());
    private int attempts = 0;

    SendProgress(List<Document> batchedDocs) {
      this.batchedDocs = batchedDocs;
      this.pending = batchedDocs;
    }

    /**
     * Checks every document of the batch that has not been left out yet, and leaves out those the check fails for:
     * resolved or pending, they are never sent again and have no result.
     */
    void leaveOutNotOwned(Predicate<Document> ownsInput) {
      boolean any = false;
      for (Document doc : batchedDocs) {
        if (!notOwned.contains(doc) && !ownsInput.test(doc)) {
          notOwned.add(doc);
          permanent.remove(doc);
          latest.remove(doc);
          any = true;
        }
      }
      if (any) {
        pending = pending.stream().filter(doc -> !notOwned.contains(doc)).toList();
      }
    }

    /** The documents the ownership check has left out, in batch order. */
    List<Document> notOwned() {
      return notOwned.isEmpty() ? List.of() : batchedDocs.stream().filter(notOwned::contains).toList();
    }

    int batchSize() {
      return batchedDocs.size();
    }

    boolean hasPending() {
      return !pending.isEmpty();
    }

    PendingSend nextSend() {
      attempts++;
      return new PendingSend(pending, attempts, attempts > maxRetries);
    }

    /** Records the result of an attempt that returned. Returns whether it left a failure that warrants a retry. */
    boolean recordAttemptResult(PendingSend send, List<IndexerFailure> failures) {
      Set<Document> unreported = Collections.newSetFromMap(new IdentityHashMap<>());
      unreported.addAll(send.documents());
      Map<Document, IndexerFailure> stillPending = new IdentityHashMap<>();
      boolean anyRetryable = false;

      for (IndexerFailure failure : failures) {
        if (!unreported.remove(failure.document())) {
          log.error("sendToIndex reported a failure for doc {}, which is not an instance from its send or was already "
              + "reported. The rest of the send will be failed.", failure.document().getId(), failure.cause());
          if (unmatched == null) {
            unmatched = failure;
          }
        } else if (failure.isNotSent()) {
          stillPending.put(failure.document(), failure);
        } else if (isRetryable(failure.cause())) {
          stillPending.put(failure.document(), failure);
          anyRetryable = true;
        } else {
          permanent.put(failure.document(), failure);
        }
      }

      if (unmatched != null) {
        unreportedWithUnmatched = unreported;
      }
      latest = stillPending;
      pending = send.documents().stream().filter(stillPending::containsKey).toList();
      // After a failure that can't be matched, there is no telling which documents were applied, so retrying is unsafe.
      return anyRetryable && unmatched == null;
    }

    /** Whether an attempt applied or permanently failed a document that is still owned. */
    boolean anyResolved() {
      return pending.size() + notOwned.size() < batchedDocs.size();
    }

    /** The batch's failures once no further attempt will be made: each failed document once, in batch order. */
    List<IndexerFailure> failures() {
      // The usual case: every document was applied.
      if (permanent.isEmpty() && latest.isEmpty() && unmatched == null) {
        return List.of();
      }

      // A document of the last send was rejected and there is no telling which one, so none of the documents that send
      // left unreported can be reported as succeeded.
      Exception unmatchedCause = unmatched == null ? null : new IndexerException("sendToIndex reported a failure for doc "
          + unmatched.document().getId() + " that could not be matched to a document in its send: "
          + unmatched.cause().getMessage(), unmatched.cause());
      // Shared by the not-sent documents, and built only if there is one.
      Exception notSentCause = null;

      List<IndexerFailure> result = new ArrayList<>();
      for (Document doc : batchedDocs) {
        if (notOwned.contains(doc)) {
          continue;
        }
        IndexerFailure failure = permanent.getOrDefault(doc, latest.get(doc));
        if (failure == null) {
          if (unreportedWithUnmatched.contains(doc)) {
            result.add(new IndexerFailure(doc, unmatchedCause));
          }
        } else if (failure.isNotSent()) {
          if (notSentCause == null) {
            notSentCause = notSentCause();
          }
          result.add(new IndexerFailure(doc, notSentCause));
        } else {
          result.add(failure);
        }
      }
      return result;
    }

    // Why a document that was still held back after the last attempt failed: the first retryable failure of that
    // attempt, if it had one.
    private Exception notSentCause() {
      Exception blocker = pending.stream()
          .map(latest::get)
          .filter(failure -> failure != null && !failure.isNotSent())
          .map(IndexerFailure::cause)
          .findFirst().orElse(null);
      return blocker != null
          ? new IndexerException("Not sent, because an earlier document in its batch failed: " + blocker.getMessage(),
              blocker)
          : new IndexerException("Not sent, because an earlier document in its batch failed.");
    }

    /** The batch's failures when the last attempt threw: the permanent failures, and every pending document. */
    List<IndexerFailure> failuresWithPendingFailedBy(Exception thrown) {
      Set<Document> pendingDocs = Collections.newSetFromMap(new IdentityHashMap<>());
      pendingDocs.addAll(pending);
      List<IndexerFailure> result = new ArrayList<>();
      for (Document doc : batchedDocs) {
        if (permanent.containsKey(doc)) {
          result.add(permanent.get(doc));
        } else if (pendingDocs.contains(doc)) {
          result.add(new IndexerFailure(doc, thrown));
        }
      }
      return result;
    }
  }

  /**
   * Records metrics and sends FAIL / FINISH events for a sent batch, then marks it complete. Always runs on the indexer
   * thread.
   */
  private void completeBatch(List<Document> dispatchedDocs, SendOutcome outcome) {
    // Documents not sent (or whose retries stopped) because this indexer may no longer own their input get no events
    // and are not marked complete: whichever consumer owns the input now re-delivers them and emits their events. The
    // messenger is told, so it can re-poll them if it turns out to own them still.
    if (outcome.notSent()) {
      log.warn("Did not send {} document(s): this indexer may no longer own their input (its consumer was evicted from "
          + "its group or lost the partition). They are left uncommitted for re-delivery.", dispatchedDocs.size());
      reportNotSent(dispatchedDocs);
      return;
    }
    // The rest of this method is about the documents that were sent, which is the whole batch unless the ownership
    // check left some out.
    List<Document> batchedDocs = dispatchedDocs;
    if (!outcome.notOwned().isEmpty()) {
      Set<Document> notOwned = Collections.newSetFromMap(new IdentityHashMap<>());
      notOwned.addAll(outcome.notOwned());
      batchedDocs = dispatchedDocs.stream().filter(doc -> !notOwned.contains(doc)).toList();
      log.warn("Left {} of a batch's {} document(s) out of its send: this indexer may no longer own their input (its "
          + "consumer was evicted from its group, or the partition was lost or is being read again). They are left "
          + "uncommitted for re-delivery.",
          outcome.notOwned().size(), dispatchedDocs.size());
      reportNotSent(outcome.notOwned());
    }
    completeSent(batchedDocs, outcome);
  }

  private void reportNotSent(List<Document> docs) {
    try {
      messenger.batchNotSent(docs);
    } catch (Exception e) {
      restoreInterrupt(e);
      log.error("Error reporting documents that were not sent.", e);
    }
  }

  // Completes the documents of a batch that were sent: all of it, or all but those the ownership check left out.
  private void completeSent(List<Document> batchedDocs, SendOutcome outcome) {
    // An Error (OutOfMemoryError, etc.) means the send did not run to a defined conclusion — the batch's documents were
    // not indexed. Two things must happen on that path, and they are deliberately split:
    //  - FAIL events are still sent for every document, so the run's publisher stops tracking them and does not hang
    //    waiting for completions that will never come. (This is the Exception path's behavior too.)
    //  - batchComplete is NOT called, so a commit-on-completion messenger (Kafka/Hybrid) does not commit offsets for
    //    documents that were never indexed; they stay uncommitted and are re-delivered on restart rather than lost.
    //    (markComplete is set false below.)
    boolean markComplete = true;
    failTopicUnavailable = false;
    try {
      if (outcome.error() != null) {
        throw outcome.error();
      }
      // The send's own elapsed time, measured in sendWithRetry. Time spent waiting for a free slot or behind an older
      // batch (see ConcurrentDispatcher) is not included, so this stays a measure of the backend.
      histogram.update(outcome.elapsedNanos() / batchedDocs.size());

      // Account for documents by identity: two documents with the same content are different documents, and each needs
      // exactly one FINISH or FAIL event.
      Set<Document> nonFailedDocs = Collections.newSetFromMap(new IdentityHashMap<>());
      nonFailedDocs.addAll(batchedDocs);

      // sendWithRetry has matched every failure to a document of the batch, each at most once (see SendProgress).
      for (IndexerFailure failure : outcome.failures()) {
        if (nonFailedDocs.remove(failure.document())) {
          sendFailEvent(failure.document(), failure.cause());
        }
      }

      List<Document> succeededDocs = batchedDocs.stream()
          .filter(nonFailedDocs::contains)
          .collect(Collectors.toList());

      int failedCount = batchedDocs.size() - succeededDocs.size();
      if (failedCount > 0) {
        log.warn("{} Documents were not indexed successfully.", failedCount);
      }

      meter.mark(succeededDocs.size());

      try {
        messenger.sendEvents(succeededDocs, "SUCCEEDED", Event.Type.FINISH);
        for (Document d : succeededDocs) {
          if (docLogger.isInfoEnabled()) {
            try (MDCCloseable docIdMDC = MDC.putCloseable(ID_FIELD, d.getId())) {
              docLogger.info("Sent success message for doc {}.", d.getId());
            }
          }
        }
      } catch (Exception e) {
        restoreInterrupt(e);
        List<String> docIds = succeededDocs.stream().map(Document::getId).collect(Collectors.toList());
        log.error("Error sending completion events for docs {}. RUN WILL HANG.", docIds, e);
      }
    } catch (Throwable t) {
      // Either way, nothing (or essentially nothing) was indexed, so every document is treated as failed: send a FAIL
      // event for each so the publisher stops tracking it and the run can terminate rather than hang.
      String message = t.getMessage();
      log.error("Error sending documents to index: {}", message, t);
      for (Document d : batchedDocs) {
        sendFailEvent(d, t);
      }
      // An Error (OutOfMemoryError, etc.) must never be swallowed, and must not mark the batch complete — the documents
      // were not indexed, so committing their offsets would lose them. FAIL events were still sent just above, so the
      // run does not hang; the uncommitted offsets let a Kafka/Hybrid messenger re-deliver the batch on restart.
      if (t instanceof Error error) {
        markComplete = false;
        throw error;
      }
    } finally {
      // Mark the batch complete for a normal outcome or a (handled) Exception, where the batch ran to a defined
      // conclusion and its documents are accounted for as succeeded or failed. Skip it only for an Error (see above).
      if (markComplete) {
        try {
          messenger.batchComplete(batchedDocs);
        } catch (Exception e) {
          restoreInterrupt(e);
          log.error("Error marking batch complete.", e);
        }
      }
    }
  }

  /**
   * Sends a FAIL event for the given document, with the cause as its reason, setting up MDC context
   * for structured logging. When indexer.sendFailedDocsToTopic is set, first copies the document to the fail topic.
   */
  private void sendFailEvent(Document d, Throwable cause) {
    String reason = Event.failureMessage(cause);
    sendToFailTopic(d, reason);
    try (MDCCloseable docIdMDC = MDC.putCloseable(ID_FIELD, d.getId())) {
      if (d.getRunId() != null) {
        MDC.pushByKey(RUNID_FIELD, d.getRunId());
      }
      messenger.sendEvent(d, reason, Event.Type.FAIL);
      docLogger.error("Document FAILED during indexing: {}. Reason: {}", d.getId(), reason);
      failedDocLogger.atError().setMessage(() -> d.toString()).log();
    } catch (Exception e) {
      restoreInterrupt(e);
      docLogger.error("Couldn't send failure event for doc {}. RUN WILL HANG.", d.getId(), e);
    } finally {
      if (d.getRunId() != null) {
        MDC.popByKey(RUNID_FIELD);
      }
    }
  }

  // The copy is best-effort: the FAIL event and the FailedDocuments log record the failure whether or not the copy is
  // made, so a failed copy is logged and the batch is still marked complete. Holding back the batch's offsets instead
  // would stop the commit frontier on the partition until a restart or rebalance.
  private void sendToFailTopic(Document d, String reason) {
    if (!sendFailedDocsToTopic) {
      return;
    }
    if (failTopicUnavailable) {
      docLogger.error("Document {} was not copied to the fail topic: an earlier copy in this batch could not be sent, "
          + "so the rest of the batch is not copied.", d.getId());
      return;
    }
    try {
      // Document is sealed, so every Document is a JsonDocument
      ((JsonDocument) d).setFailureMetadata(reason, "indexer", Instant.now());
      messenger.sendFailed(d);
    } catch (Exception e) {
      restoreInterrupt(e);
      docLogger.error("Document {} could not be sent to the fail topic.", d.getId(), e);
      if (!(e instanceof MessengerException messengerException && messengerException.isDocumentSpecific())) {
        failTopicUnavailable = true;
      }
    }
  }

  // Restores the interrupt flag if a messenger call during completion failed because the indexer thread was
  // interrupted. Nothing in Lucille interrupts the indexer thread (the Runner and WorkerIndexer stop it with
  // terminate() and join()), so this only matters when other code embeds Lucille and interrupts the thread itself,
  // which is considered unlikely. A call that blocks interruptibly (such as the Hybrid messenger's offset handoff)
  // clears the flag when it is interrupted; messengers restore it before throwing a MessengerException, but one that
  // does not would leave it cleared, so it is restored here too. That lets the next poll see the interrupt and stop the
  // run. The batch whose call failed is re-delivered or superseded by a later commit.
  private static void restoreInterrupt(Exception e) {
    if (e instanceof InterruptedException || e.getCause() instanceof InterruptedException) {
      Thread.currentThread().interrupt();
    }
  }

  // The two steps of a send, for the dispatcher. A separate class, so that they are not part of the Indexer's public API.
  private final class Processor implements BatchProcessor {

    @Override
    public SendOutcome sendWithRetry(List<Document> batchedDocs) {
      return Indexer.this.sendWithRetry(batchedDocs);
    }

    @Override
    public void completeBatch(List<Document> batchedDocs, SendOutcome outcome) {
      Indexer.this.completeBatch(batchedDocs, outcome);
    }
  }

  /**
   * Whether this Indexer is in bypass mode (test mode, or indexer.sendEnabled: false), when the destination is not
   * contacted. {@link #sendToIndex} and {@link #checkConnection} are not called, so this matters mainly for not creating
   * a client.
   */
  protected final boolean isBypass() {
    return bypass;
  }

  /** The configured indexer.idOverrideField, or null if not set. See {@link #getDocIdOverride}. */
  protected final String getIdOverrideField() {
    return idOverrideField;
  }

  /** The configured indexer.indexOverrideField, or null if not set. See {@link #getIndexOverride}. */
  protected final String getIndexOverrideField() {
    return indexOverrideField;
  }

  /** The configured indexer.deletionMarker.field, or null if not set. See {@link #isMarkedForDeletion}. */
  protected final String getDeletionMarkerField() {
    return deletionMarkerField;
  }

  /** The configured indexer.deletionMarker.value, or null if not set. See {@link #isMarkedForDeletion}. */
  protected final String getDeletionMarkerValue() {
    return deletionMarkerValue;
  }

  /**
   * The name of the destination field a delete-by-query document matches on: the value of the document field named by
   * indexer.deleteByQuery.fieldNameField. Call it only for a document where {@link #isDeleteByQuery} is true.
   */
  protected final String getDeleteByQueryFieldName(Document doc) {
    return doc.getString(deleteByQueryFieldNameField);
  }

  /**
   * The value a delete-by-query document matches: the value of the document field named by
   * indexer.deleteByQuery.valueField. Call it only for a document where {@link #isDeleteByQuery} is true.
   */
  protected final String getDeleteByQueryValue(Document doc) {
    return doc.getString(deleteByQueryValueField);
  }

  /** The filter built from the configured indexer.includeFields and indexer.excludeFields. */
  protected final FieldFilter getFieldFilter() {
    return fieldFilter;
  }

  /**
   * Whether the retry policy retries a batch when {@link #sendToIndex} throws the given exception or returns it for a
   * document: it is an {@link IndexerRetryableException} whose status code is in indexer.retryableStatusCodes. Always
   * false when indexer.maxRetries is not set.
   */
  protected final boolean isRetryable(Throwable e) {
    return e instanceof IndexerRetryableException retryable && retryableStatusCodes.contains(retryable.getStatusCode());
  }

  /**
   * Returns the id the given document is written under at the destination: its {@link #getDocIdOverride} value when it
   * has one, otherwise its document id.
   */
  protected final String getDestinationId(Document doc) {
    String override = getDocIdOverride(doc);
    return override != null ? override : doc.getId();
  }

  /**
   * Returns the value of the configured idOverrideField on the given document, to be used as the
   * document's ID when sending to the index in place of {@link Document#ID_FIELD}.
   * Returns null if idOverrideField is not configured, or the document does not have that field. To get the id to write
   * a document under, use {@link #getDestinationId}.
   */
  protected String getDocIdOverride(Document doc) {
    if (idOverrideField != null && doc.has(idOverrideField)) {
      return doc.getString(idOverrideField);
    }
    return null;
  }

  /**
   * Returns the index that should be the destination for the given doc, in place of the default
   * index. Returns null if no index override should be applied for the given document.
   */
  protected String getIndexOverride(Document doc) {
    if (indexOverrideField != null && doc.has(indexOverrideField)) {
      return doc.getString(indexOverrideField);
    }
    return null;
  }

  /**
   * Returns the document's fields, with the field filter applied and without {@link Document#CHILDREN_FIELD} or
   * {@link Document#INDEXING_EXCLUDED_FIELDS},
   * converted to plain Java values (Strings, numbers, booleans, Lists, Maps, byte arrays) by {@link Document#asMap()}.
   * The map is a full copy that callers may modify freely. Children are never included; an indexer that sends them
   * reads them from {@link Document#getChildren()}.
   *
   * <p>Use this for a destination client that needs plain Java values, such as Solr's. For a client that serializes
   * the map to JSON with Jackson, {@link #getRawIndexerDoc} avoids the conversion.
   */
  protected final Map<String, Object> getConvertedIndexerDoc(Document doc) {
    Map<String, Object> indexerDoc = doc.asMap();
    indexerDoc.remove(Document.CHILDREN_FIELD);
    indexerDoc.keySet().removeAll(Document.INDEXING_EXCLUDED_FIELDS);
    if (fieldFilter.isActive()) {
      indexerDoc.keySet().removeIf(key -> !fieldFilter.shouldInclude(key));
    }
    return indexerDoc;
  }

  /**
   * Returns the document's fields, with the field filter applied and without {@link Document#CHILDREN_FIELD} or
   * {@link Document#INDEXING_EXCLUDED_FIELDS}, for a
   * destination client that serializes the map to JSON with Jackson, such as the OpenSearch and Elasticsearch clients.
   * Only the top-level map is new: its values are the document's own JsonNodes, not converted copies, so nothing is
   * converted that the client will serialize again anyway.
   *
   * <p>The JSON written for the result is the same as for {@link #getConvertedIndexerDoc}. To keep it
   * so, a value that is or contains a null is converted as getConvertedIndexerDoc converts it, because a mapper may
   * leave out null map values (the OpenSearch and Elasticsearch clients' mappers do) but always writes the nulls inside
   * a JsonNode.
   *
   * <p>The map shares state with the Document. Callers may add, remove or replace entries but must not modify the
   * values, and the Document must not be modified until the map has been serialized.
   */
  protected Map<String, Object> getRawIndexerDoc(Document doc) {
    // Document is sealed, so every Document is a JsonDocument
    ObjectNode data = ((JsonDocument) doc).data;
    Map<String, Object> indexerDoc = new LinkedHashMap<>();
    for (Iterator<Map.Entry<String, JsonNode>> it = data.fields(); it.hasNext(); ) {
      Map.Entry<String, JsonNode> field = it.next();
      String name = field.getKey();
      JsonNode value = field.getValue();
      if (Document.CHILDREN_FIELD.equals(name) || Document.INDEXING_EXCLUDED_FIELDS.contains(name)
          || !fieldFilter.shouldInclude(name)) {
        continue;
      }
      indexerDoc.put(name, containsNull(value) ? JsonDocument.MAPPER.convertValue(value, Object.class) : value);
    }
    return indexerDoc;
  }

  /**
   * The ids a batch writes at the destination: for each document, the id it is written under (its idOverrideField value,
   * or its document id) and, recursively, the ids of its children, which are written under their own document ids. The
   * ConcurrentDispatcher uses this to keep two batches that would write the same id from being in flight together, so
   * that writes and deletes of the same document are applied in order.
   */
  private Set<String> destinationIds(List<Document> batchedDocs) {
    Set<String> ids = new HashSet<>();
    for (Document doc : batchedDocs) {
      ids.add(getDestinationId(doc));
      addChildIds(doc, ids);
    }
    return ids;
  }

  private static void addChildIds(Document doc, Set<String> ids) {
    if (!doc.hasChildren()) {
      return;
    }
    for (Document child : doc.getChildren()) {
      ids.add(child.getId());
      addChildIds(child, ids);
    }
  }

  /**
   * Whether the document is marked for deletion: the configured indexer.deletionMarker.field is present and non-null and
   * equals indexer.deletionMarker.value. Returns false unless deletionMarker is configured. Shared by the Solr,
   * OpenSearch, Elasticsearch and Pinecone indexers, which use it to decide between uploading a document and deleting it.
   */
  protected boolean isMarkedForDeletion(Document doc) {
    return deletionMarkerField != null
        && doc.hasNonNull(deletionMarkerField)
        && doc.getString(deletionMarkerField).equals(deletionMarkerValue);
  }

  /**
   * Whether the document is a delete-by-query: it {@link #isMarkedForDeletion} and carries both fields that
   * indexer.deleteByQuery names. A marked document without them is deleted by ID instead. Its target is given by
   * {@link #getDeleteByQueryFieldName} and {@link #getDeleteByQueryValue}. A delete-by-query can match documents in any
   * batch, so it also forces its batch to be sent alone when maxConcurrentBatches is greater than 1.
   */
  protected boolean isDeleteByQuery(Document doc) {
    return isMarkedForDeletion(doc)
        && deleteByQueryFieldNameField != null
        && doc.has(deleteByQueryFieldNameField)
        && doc.has(deleteByQueryValueField);
  }

  private static boolean containsNull(JsonNode node) {
    if (node.isNull()) {
      return true;
    }
    for (JsonNode child : node) {
      if (containsNull(child)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Starts an Indexer reading from Kafka for the pipeline named by the first argument (or by
   * <code>indexer.pipeline</code>). The process runs until it is told to stop (SIGINT or SIGTERM); if the indexer
   * thread stops on its own, the process exits 1. The body of this entry point is {@link Launch#indexer}.
   */
  public static void main(String[] args) throws Exception {
    Launch.indexer(args);
  }

  private static boolean isEmptyList(ConfigValue value) {
    return value instanceof ConfigList list && list.isEmpty();
  }

  private void validateIndexerConfigs(Config config) {
    // Validate the general "indexer" entry in the Config. (This Spec is same for all indexers.)
    String indexerConfigKey = getIndexerConfigKey();
    Config genericConfig = config;

    // Apart from the generic deletionMarker and deleteByQuery blocks, an object is either this indexer's block or another
    // indexer's, which indexer.type may be choosing among. Anything else is a mistake.
    for (Map.Entry<String, ConfigValue> entry : config.root().entrySet()) {
      String key = entry.getKey();
      if (entry.getValue().valueType() != ConfigValueType.OBJECT || GENERIC_BLOCKS.contains(key)) {
        continue;
      }
      genericConfig = genericConfig.root().withoutKey(key).toConfig();
      if (key.equals(indexerConfigKey)) {
        continue;
      }
      if (key.equalsIgnoreCase(indexerConfigKey)) {
        throw new IllegalArgumentException("Config block indexer." + key + " must be named indexer." + indexerConfigKey + ".");
      }
      List<String> registeredTypes = IndexerFactory.getRegisteredTypes();
      if (registeredTypes.stream().noneMatch(key::equalsIgnoreCase)) {
        throw new IllegalArgumentException("Unknown config block indexer." + key + ", which " + getClass().getSimpleName()
            + " does not use. Available types on the classpath: " + registeredTypes
            + ". Remove the block, or ensure the module providing this indexer is on the classpath.");
      }
      log.warn("Ignoring config block indexer.{}, which {} does not use.", key, getClass().getSimpleName());
    }

    SpecBuilder.withoutDefaults()
        .optionalString("type", "class", "pipeline", "idOverrideField", "indexOverrideField")
        .optionalParent("deletionMarker", DELETION_MARKER_SPEC)
        .optionalParent("deleteByQuery", DELETE_BY_QUERY_SPEC)
        .optionalNumber("batchSize", "batchByteSize", "batchTimeoutMs", "maxRetries", "retryWaitDurationMs",
            "retryMaxWaitDurationMs", "retryRandomizationFactor", "maxConcurrentBatches")
        .optionalBoolean("sendEnabled", "sendFailedDocsToTopic")
        .optionalList("includeFields", new TypeReference<List<String>>(){})
        .optionalList("excludeFields", new TypeReference<List<String>>(){})
        .optionalList("retryableStatusCodes", new TypeReference<List<Integer>>(){}).build()
        .validate(genericConfig, "Indexer");

    List<String> unsupported = getUnsupportedSettings().stream()
        .filter(setting -> config.hasPath(setting) && !isEmptyList(config.getValue(setting)))
        .sorted()
        .collect(Collectors.toList());
    if (!unsupported.isEmpty()) {
      throw new IllegalArgumentException(getClass().getSimpleName() + " does not support these indexer settings: " + unsupported + ".");
    }

    // Validate the specific implementation in the config (solr, elasticsearch, csv, ...) if it is present / needed.
    // This spec is unique to the implementation and must be public + static under "SPEC".
    if (indexerConfigKey != null && config.hasPath(indexerConfigKey)) {
      Config specificImplConfig = config.getConfig(indexerConfigKey);
      Spec.of(getClass()).validate(specificImplConfig, indexerConfigKey);
    }
  }

  public int getBatchCapacity() {
    return batch.getCapacity();
  }
}
