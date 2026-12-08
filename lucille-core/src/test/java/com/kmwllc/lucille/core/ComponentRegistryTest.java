package com.kmwllc.lucille.core;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.kmwllc.lucille.connector.SequenceConnector;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.stage.ExtractEntities;
import com.kmwllc.lucille.stage.NopStage;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ComponentRegistryTest {

  // the nested DropDocument below shadows this class's simple name
  private static final Class<?> REAL_DROP_DOCUMENT = com.kmwllc.lucille.stage.DropDocument.class;

  @Rule
  public TemporaryFolder tempFolder = new TemporaryFolder();

  @Test
  public void testSimpleNameResolvesToRegisteredStage() throws Exception {
    assertEquals(ExtractEntities.class, ComponentRegistry.resolve("ExtractEntities", Stage.class));
  }

  @Test
  public void testSimpleNameResolvesToRegisteredConnector() throws Exception {
    assertEquals(SequenceConnector.class, ComponentRegistry.resolve("SequenceConnector", Connector.class));
  }

  @Test
  public void testFullyQualifiedNameResolvesWithoutRegistration() throws Exception {
    // NopStage is a test class, so it is not registered
    assertEquals(NopStage.class, ComponentRegistry.resolve(NopStage.class.getName(), Stage.class));
    assertEquals(ExtractEntities.class, ComponentRegistry.resolve(ExtractEntities.class.getName(), Stage.class));
  }

  @Test
  public void testUnregisteredSimpleNameIsNotFound() {
    ClassNotFoundException e = assertThrows(ClassNotFoundException.class,
        () -> ComponentRegistry.resolve("NopStage", Stage.class));
    assertTrue(e.getMessage(), e.getMessage().contains("Stage class not found: NopStage"));
    assertTrue(e.getMessage(), e.getMessage().contains("use the fully qualified class name"));
  }

  @Test
  public void testMisspelledSimpleNameSuggestsCloseNames() {
    ClassNotFoundException e = assertThrows(ClassNotFoundException.class,
        () -> ComponentRegistry.resolve("ExtractEntites", Stage.class));
    assertTrue(e.getMessage(), e.getMessage().contains("Did you mean ExtractEntities?"));
  }

  @Test
  public void testSimpleNameMatchesCaseExactly() {
    ClassNotFoundException e = assertThrows(ClassNotFoundException.class,
        () -> ComponentRegistry.resolve("extractentities", Stage.class));
    assertTrue(e.getMessage(), e.getMessage().contains("Did you mean ExtractEntities?"));
  }

  @Test
  public void testSimpleNameOfOtherBaseTypeIsNotFound() {
    // SequenceConnector is registered as a Connector, not a Stage
    assertThrows(ClassNotFoundException.class, () -> ComponentRegistry.resolve("SequenceConnector", Stage.class));
  }

  @Test
  public void testFullyQualifiedNameOfWrongTypeIsRejected() {
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> ComponentRegistry.resolve(SequenceConnector.class.getName(), Stage.class));
    assertEquals("Class " + SequenceConnector.class.getName() + " is not a Stage", e.getMessage());
  }

  @Test
  public void testUnknownFullyQualifiedNameIsNotFound() {
    assertThrows(ClassNotFoundException.class, () -> ComponentRegistry.resolve("com.example.Missing", Stage.class));
  }

  @Test
  public void testBlankNameIsRejected() {
    assertThrows(IllegalArgumentException.class, () -> ComponentRegistry.resolve(" ", Stage.class));
  }

  @Test
  public void testSimpleNameRegisteredTwiceIsAmbiguous() throws Exception {
    // register a second Stage named DropDocument alongside the real one
    withExtraStageRegistrations(List.of("# a comment line", ComponentRegistryTest.DropDocument.class.getName()), () -> {
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
          () -> ComponentRegistry.resolve("DropDocument", Stage.class));
      assertTrue(e.getMessage(), e.getMessage().contains("ambiguous"));
      assertTrue(e.getMessage(), e.getMessage().contains(REAL_DROP_DOCUMENT.getName()));
      assertTrue(e.getMessage(), e.getMessage().contains(ComponentRegistryTest.DropDocument.class.getName()));

      // fully qualified names still pick one
      assertEquals(REAL_DROP_DOCUMENT, ComponentRegistry.resolve(REAL_DROP_DOCUMENT.getName(), Stage.class));
    });
  }

  @Test
  public void testRegisteredClassThatCannotLoadIsReported() throws Exception {
    withExtraStageRegistrations(List.of("com.example.missing.Vanished"), () -> {
      ClassNotFoundException e = assertThrows(ClassNotFoundException.class,
          () -> ComponentRegistry.resolve("Vanished", Stage.class));
      assertTrue(e.getMessage(), e.getMessage().contains("registered on the classpath but could not be loaded"));
    });
  }

  @Test
  public void testRegisteredClassNamesIncludeEveryModuleOnClasspath() {
    assertTrue(ComponentRegistry.getRegisteredClassNames(Stage.class).contains(ExtractEntities.class.getName()));
    assertTrue(ComponentRegistry.getRegisteredClassNames(Connector.class).contains(SequenceConnector.class.getName()));
  }

  @Test
  public void testSimpleNameOfNestedClass() {
    assertEquals("DropDocument", ComponentRegistry.simpleName(ComponentRegistryTest.DropDocument.class.getName()));
    assertEquals("ExtractEntities", ComponentRegistry.simpleName(ExtractEntities.class.getName()));
  }

  @Test
  public void testStageFromConfigAcceptsSimpleName() throws Exception {
    Config config = ConfigFactory.parseString("{class: DropDocument, name: drop}");
    Stage stage = Stage.fromConfig(config);
    assertEquals(REAL_DROP_DOCUMENT, stage.getClass());
  }

  @Test
  public void testStageFromConfigReportsMissingSimpleName() {
    Config config = ConfigFactory.parseString("{class: DropDocumnt}");
    StageException e = assertThrows(StageException.class, () -> Stage.fromConfig(config));
    assertTrue(e.getMessage(), e.getMessage().startsWith("Stage class not found: DropDocumnt."));
    assertTrue(e.getMessage(), e.getMessage().contains("Did you mean DropDocument?"));
  }

  @Test
  public void testStageFromConfigReportsMissingFullyQualifiedName() {
    Config config = ConfigFactory.parseString("{class: com.example.Missing}");
    StageException e = assertThrows(StageException.class, () -> Stage.fromConfig(config));
    assertEquals("Stage class not found: com.example.Missing", e.getMessage());
  }

  @Test
  public void testConnectorFromConfigAcceptsSimpleName() throws Exception {
    Config config = ConfigFactory.parseString("{connectors: [{class: SequenceConnector, numDocs: 1}]}");
    List<Connector> connectors = Connector.fromConfig(config);
    assertEquals(SequenceConnector.class, connectors.get(0).getClass());
  }

  @Test
  public void testConnectorFromConfigReportsMissingSimpleName() {
    Config config = ConfigFactory.parseString("{connectors: [{class: SequenceConector, numDocs: 1}]}");
    ConnectorException e = assertThrows(ConnectorException.class, () -> Connector.fromConfig(config));
    assertTrue(e.getMessage(), e.getMessage().contains("Did you mean SequenceConnector?"));
  }

  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  // Runs the given code with a context class loader that adds a Stage service file listing the given lines.
  private void withExtraStageRegistrations(List<String> lines, ThrowingRunnable code) throws Exception {
    File root = tempFolder.newFolder();
    Path services = root.toPath().resolve("META-INF/services/" + Stage.class.getName());
    Files.createDirectories(services.getParent());
    Files.write(services, lines);

    Thread thread = Thread.currentThread();
    ClassLoader original = thread.getContextClassLoader();
    try (URLClassLoader loader = new URLClassLoader(new URL[]{root.toURI().toURL()}, original)) {
      thread.setContextClassLoader(loader);
      code.run();
    } finally {
      thread.setContextClassLoader(original);
    }
  }

  // A second Stage with the same simple name as com.kmwllc.lucille.stage.DropDocument.
  public static class DropDocument extends Stage {

    public static final Spec SPEC = SpecBuilder.stage().build();

    public DropDocument(Config config) {
      super(config);
    }

    @Override
    public Iterator<Document> processDocument(Document doc) {
      return null;
    }
  }
}
