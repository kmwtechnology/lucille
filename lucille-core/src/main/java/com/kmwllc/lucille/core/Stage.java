package com.kmwllc.lucille.core;

import com.codahale.metrics.Counter;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.SharedMetricRegistries;
import com.codahale.metrics.Timer;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.util.LogUtils;
import com.typesafe.config.Config;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import org.apache.commons.collections4.iterators.IteratorChain;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * An operation that can be performed on a Document.<br>
 * This abstract class provides some base functionality which should be applicable to all Stages.
 *
 * <p> All implementations must declare a <code>public static Spec SPEC</code> defining the Stage's properties. This Spec will be accessed
 * reflectively in the super constructor, so the Stage will not function without declaring a Spec. The Config provided
 * to <code>super()</code> will be validated against the Spec. Validation errors will reference the Stage's <code>name</code>.
 * SPEC is looked up on the implementation class itself, not on its superclasses, so a class extending another Stage must declare its own.
 *
 * <p> A {@link SpecBuilder#stage()} always has "name", "class", "conditions", "enabled", and "conditionPolicy" as legal properties.
 *
 * <p> Stages can be disabled by setting <code>enabled: false</code>. Stages default to being enabled.
 * When <code>enabled</code> is <code>false</code>, the Stage is left out of the Pipeline: it is never started and processes no
 * Documents. Its config is still validated, for which the Stage is constructed and then stopped without being started. It is the
 * responsibility of <b>users</b> of the Stage class to check <code>enabled</code>. The Stage class itself holds no information
 * pertaining to the <code>enabled</code> property.
 *
 * <p> Config Parameters (Conditions):
 * <ul>
 *   <li>fields (List&lt;String&gt;, Optional) : The fields which will be used to determine if
 *       this stage should be applied. Turns off conditional execution by default.
 *   <li>values (List&lt;String&gt;, Optional) : The values which we will search the
 *       conditional fields for. If not set, only the existence of fields is checked.
 *   <li>operator (String, Optional) : The operator to determine conditional execution.
 *       Can be 'must' or 'must_not'. Defaults to must.
 * </ul>
 *
 * <p> Errors: a Stage reports that it cannot process a Document by throwing a {@link StageException} from
 * {@link #processDocument(Document)}. A RuntimeException, or an Error local to the Document such as a
 * StackOverflowError, is handled the same way: the Worker fails the Document (and any child it has already announced)
 * with a FAIL event whose message is the exception's message, and carries on with the next Document. Only a fatal Error,
 * such as an OutOfMemoryError, stops the Worker. Every such failure, including one thrown while producing a child
 * Document, is counted in the Stage's error metric. A Stage should not throw for ordinary variation in its input, such
 * as a missing source field; it should leave the Document unchanged instead.
 *
 * <p> Threads: each Worker thread has its own instance of each Stage. The thread that creates the Worker calls
 * {@link #start()} before the Worker thread begins. The Worker thread then makes every call to
 * {@link #processDocument(Document)}, and calls {@link #stop()} when it ends. These calls never overlap, so a Stage's
 * instance fields need no synchronization, but a resource that must be used on the thread that created it should not be
 * created in {@link #start()}. State shared between instances, such as a static field, must be thread-safe.
 */
public abstract class Stage {

  private static final Logger docLogger = LoggerFactory.getLogger("com.kmwllc.lucille.core.DocLogger");

  protected final Config config;
  private final Predicate<Document> condition;
  private String name;

  private Timer timer;
  private Timer.Context context;
  private Counter errorCounter;
  private Counter childCounter;

  /**
   * Creates a Stage without any optional / required properties, other than the default legal properties for all Stages.
   * @param config The configuration for the Stage.
   */
  public Stage(Config config) {
    if (config == null) {
      throw new IllegalArgumentException("Config cannot be null");
    }

    this.name = ConfigUtils.getStringOrDefault(config, "name", null);

    this.config = config;

    // A spec.stage() validates the stage config AND the conditions as well
    Spec.of(getClass()).validate(config, getDisplayName());

    this.condition = getMergedConditions();
  }

  private Predicate<Document> getMergedConditions() {
    List<Predicate<Document>> conditions =
        !config.hasPath("conditions")
            ? Collections.emptyList()
            : config.getConfigList("conditions").stream()
                .map(Condition::fromConfig)
                .collect(Collectors.toUnmodifiableList());

    if (conditions.isEmpty()) {
      return (x -> true);
    }

    String conditionPolicy = ConfigUtils.getStringOrDefault(config, "conditionPolicy", "all");

    if ("any".equalsIgnoreCase(conditionPolicy)) {
      return conditions.stream().reduce(c -> false, Predicate::or);
    } else if ("all".equalsIgnoreCase(conditionPolicy)) {
      return conditions.stream().reduce(c -> true, Predicate::and);
    } else {
      throw new IllegalArgumentException("Unsupported condition policy: " + conditionPolicy);
    }
  }

  /**
   * Starts this stage, performing any setup if needed. Acquire resources such as connections, clients and models here,
   * not in the constructor: a stage may be constructed only to validate its config and then stopped without being
   * started.
   * @throws StageException If an error occurs.
   */
  public void start() throws StageException {
  }

  /**
   * Stops this stage, freeing any resources / closing any connections as needed. This may be called when
   * {@link #start()} was never called, as when the stage was constructed only to validate its config, or when
   * {@link #start()} failed partway. Release only what was acquired, and do nothing else that assumes the stage ran.
   * @throws StageException If an error occurs. It is logged, and does not fail the run or prevent other stages from being
   *     stopped.
   */
  public void stop() throws StageException {
  }

  /**
   * Log metrics relating to the stage's performance, if metrics have been initialized.
   */
  final void logMetrics() {
    if (timer == null || childCounter == null || errorCounter == null) {
      LoggerFactory.getLogger(Stage.class).error("Metrics not initialized");
    } else {
      LoggerFactory.getLogger(Stage.class).info(
          String.format("Stage %s metrics. Docs processed: %d. Mean latency: %.4f ms/doc. Children: %d. Errors: %d.",
              name, timer.getCount(), timer.getSnapshot().getMean() / 1000000, childCounter.getCount(), errorCounter.getCount()));
    }
  }

  /**
   * Determines if this Stage should process this Document based on the conditional execution parameters. If no
   * conditionalFields are supplied in the config, the Stage will always execute. If none of the provided conditionalFields
   * are present on the given document, this should behave the same as if the fields were present but none of the supplied
   * values were found in the fields.
   *
   * This doc should not be processed if it is set to be dropped or skipped.
   *
   * @param doc the doc to determine processing for
   * @return boolean representing - should we process this doc according to its conditionals?
   */
  final boolean shouldProcess(Document doc) {
    if (doc.isDropped() || doc.isSkipped()) {
      return false;
    }
    return condition.test(doc);
  }

  /**
   * Process this Document iff it adheres to our conditional requirements.
   *
   * <p> Public so that a Stage's tests can run a Document through its conditions; the framework calls it through
   * apply().
   *
   * @param doc the Document
   * @return a list of child documents resulting from this Stages processing
   * @throws StageException
   */
  public final Iterator<Document> processConditional(Document doc) throws StageException {
    if (shouldProcess(doc)) {
      if (timer != null) {
        context = timer.time();
      }
      try {
        docLogger.info("Stage {} to process {}.", name, doc.getId());
        return processDocument(doc);
      } finally {
        if (context != null) {
          // this only tracks the time taken to process the input document and
          // return the iterator over any children; it doesn't track the time taken
          // to actually generate the children documents by exhausting the returned iterator
          context.stop();
        }

        docLogger.info("Stage {} done processing {}.", name, doc.getId());
      }
    }

    docLogger.info("Stage {} did not process {}.", name, doc.getId());
    return null;
  }

  /**
   * Applies an operation to a Document in place and returns an Iterator over any child Documents generated
   * by the operation, not including the parent. If no child Documents are generated, the return value should be null.
   */
  public abstract Iterator<Document> processDocument(Document doc) throws StageException;

  /**
   * Applies an operation to a Document in place and returns an Iterator over any child Documents generated
   * by the operation, with the input or parent document at the end. Unlike processDocument, the return
   * value will always be non-null and will at least contain the input document.
   * If the input document has a run ID, this ID will be copied to any children that do not have it.
   */
  final Iterator<Document> apply(Document doc) throws StageException {

    Iterator<Document> children = processConditional(doc);
    Iterator<Document> parent = doc.iterator();

    if (children == null) {
      return parent;
    }
    String runId = doc.getRunId();

    Iterator<Document> wrappedChildren = new Iterator<>() {

      @Override
      public boolean hasNext() {
        return children.hasNext();
      }

      @Override
      public Document next() {
        Document child;
        try {
          child = children.next();
        } catch (RuntimeException | Error e) {
          // a failure while producing a child is this stage's failure too
          countError();
          throw e;
        }

        if (child != null) {
          if (childCounter != null) {
            childCounter.inc();
          }

          // copy the parent's RunID to the child
          // TODO: copy the parent's ID as well and store it as parentID on the child
          if ((runId != null) && !child.has(Document.RUNID_FIELD)) {
            child.initializeRunId(runId);
          }
        }

        return child;
      }

      @Override
      public void remove() {
        throw new UnsupportedOperationException();
      }
    };

    return new IteratorChain(wrappedChildren, parent);
  }

  /**
   * Wraps an Iterator over Documents so as to call apply(doc) on each doc in the sequence.
   *
   * @param docs The iterator of documents you want to wrap around.
   * @return An iterator of documents, wrapping around the given iterator, calling apply on each as they are returned.
   * @throws StageException in the event an error occurs.
   */
  final Iterator<Document> apply(Iterator<Document> docs) throws StageException {

    return new Iterator<>() {

      Iterator<Document> current = null;

      @Override
      public boolean hasNext() {
        return (current != null && current.hasNext()) || docs.hasNext();
      }

      @Override
      public Document next() {

        if (current != null && current.hasNext()) {
          return current.next();
        }

        Document d = docs.next();
        if (d == null) {
          return null;
        }

        if (d.isDropped() || d.isSkipped()) {
          return d;
        }

        try {
          current = apply(d);
        } catch (StageException e) {
          countError();
          // Iterator.next() cannot throw a checked exception. The Worker fails the document for any exception, and the
          // FAIL event's message is the StageException's own, since this wrapper adds no message of its own.
          throw new RuntimeException(e);
        } catch (RuntimeException | Error e) {
          countError();
          throw e;
        }

        if (current.hasNext()) {
          return current.next();
        }

        return null;
      }

      @Override
      public void remove() {
        throw new UnsupportedOperationException();
      }
    };
  }

  private void countError() {
    if (errorCounter != null) {
      errorCounter.inc();
    }
  }

  /**
   * Gets the name of this stage without any formatting / changes.
   */
  public String getName() {
    return name;
  }

  /**
   * Returns the class name plus the stage name in parentheses, if it is not null.
   * @return A formatted version of this stage's name.
   */
  private String getDisplayName() {
    return this.getClass().getName() +
        ((this.getName() == null) ? "" : " (" + this.getName() + ")");
  }

  /**
   * Initialize metrics and set the Stage's name based on the position if the name has not already been set.
   * @param position The position of the stage.
   * @param metricsPrefix The metricsPrefix associated with this stage.
   * @throws StageException In the event of an error.
   */
  final void initialize(int position, String metricsPrefix) throws StageException {
    if (name == null) {
      this.name = "stage_" + position;
    }

    MetricRegistry metrics = SharedMetricRegistries.getOrCreate(LogUtils.METRICS_REG);
    this.timer = metrics.timer(metricsPrefix + ".stage." + name + ".processDocumentTime");
    this.errorCounter = metrics.counter(metricsPrefix + ".stage." + name + ".errors");
    this.childCounter = metrics.counter(metricsPrefix + ".stage." + name + ".children");
  }

  /**
   * Gets this stage's config.
   * @return This stage's config.
   */
  public Config getConfig() {
    return config;
  }

  /**
   * @return The unique property names for this Stage declared in its Spec. Does not return the default properties
   * for a Stage (such as "name" and "conditions").
   */
  public final Set<String> getNonDefaultLegalProperties() {
    Set<String> propNames = Spec.of(getClass()).getLegalProperties();

    propNames.removeAll(SpecBuilder.stage().build().getLegalProperties());

    return propNames;
  }

  /**
   * Construct a Stage from a config that includes a class property. The class is a fully qualified class name, or
   * the exact simple name of a Stage registered on the classpath, such as {@code ExtractEntities}. See
   * {@link ComponentRegistry#resolve(String, Class)}.
   *
   * @throws StageException if the class cannot be found or instantiated, or its constructor throws a StageException
   *     or another checked exception
   * @throws IllegalArgumentException if the config is null, names no class or names a class that is not a Stage, if
   *     a simple name matches more than one registered Stage, or if the Stage's constructor rejects the config
   */
  public static Stage fromConfig(Config config) throws StageException {
    if (config == null) {
      throw new IllegalArgumentException("Config cannot be null");
    }
    if (!config.hasPath("class")) {
      throw new IllegalArgumentException("No Stage class specified");
    }

    String className = config.getString("class");
    Class<? extends Stage> cls;
    try {
      cls = ComponentRegistry.resolve(className, Stage.class);
    } catch (ClassNotFoundException e) {
      // a short name's message already explains the miss; a fully qualified name's message is just the name
      String message = className.contains(".") ? "Stage class not found: " + className : e.getMessage();
      throw new StageException(message, e);
    }

    Constructor<? extends Stage> constructor;
    try {
      constructor = cls.getConstructor(Config.class);
    } catch (NoSuchMethodException e) {
      throw new StageException("Stage class " + className + " has no public constructor taking a Config", e);
    }

    return newInstance(constructor, config);
  }

  private static Stage newInstance(Constructor<? extends Stage> constructor, Config config) throws StageException {
    String className = constructor.getDeclaringClass().getName();
    try {
      return constructor.newInstance(config);
    } catch (InvocationTargetException e) {
      // rethrow what the constructor threw, so a validation error reaches the caller unwrapped
      Throwable cause = e.getCause();
      if (cause instanceof StageException stageException) {
        throw stageException;
      }
      if (cause instanceof RuntimeException runtimeException) {
        throw runtimeException;
      }
      if (cause instanceof Error error) {
        throw error;
      }
      throw new StageException("Error creating stage " + className, cause);
    } catch (InstantiationException | IllegalAccessException e) {
      throw new StageException("Could not instantiate stage class " + className, e);
    }
  }
}
