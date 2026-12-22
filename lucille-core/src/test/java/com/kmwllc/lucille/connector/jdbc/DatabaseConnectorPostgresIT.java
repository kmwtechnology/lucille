package com.kmwllc.lucille.connector.jdbc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;

import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.PublisherException;
import com.kmwllc.lucille.core.PublisherImpl;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.message.TestMessenger;
import com.kmwllc.lucille.stage.QueryDatabase;
import com.kmwllc.lucille.stage.StageFactory;
import com.typesafe.config.ConfigFactory;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Runs {@link DatabaseConnector} and {@link QueryDatabase} against a live PostgreSQL server, for driver behaviour that
 * the H2 unit tests can't reproduce.
 *
 * <p>Set {@code PG_IT_URL} (for example {@code jdbc:postgresql://localhost:5432/lucille}) to run it, plus
 * {@code PG_IT_USER} and {@code PG_IT_PASSWORD} (default empty). Every test is skipped when {@code PG_IT_URL} is unset
 * and fails when it is set but the server can't be reached. CI runs it in the nightly {@code state-db} job; see
 * {@code .github/workflows/smoketests.yml}.
 */
public class DatabaseConnectorPostgresIT {

  private static final String URL = System.getenv("PG_IT_URL");
  private static final String USER = System.getenv().getOrDefault("PG_IT_USER", "");
  private static final String PASSWORD = System.getenv().getOrDefault("PG_IT_PASSWORD", "");
  private static final String DRIVER = "org.postgresql.Driver";

  // '2023-01-01 00:00:00-04' as stored in a timestamptz column
  private static final Instant EXPECTED = Instant.parse("2023-01-01T04:00:00Z");

  private final String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
  private final String parentTable = "it_parent_" + suffix;
  private final String childTable = "it_child_" + suffix;
  private final List<String> tablesToDrop = new ArrayList<>();

  private TimeZone originalTimeZone;
  private TestMessenger messenger;
  private PublisherImpl publisher;

  @Before
  public void setUp() throws Exception {
    assumeTrue("PG_IT_URL is not set", URL != null);
    if (!isReachable()) {
      fail("PG_IT_URL is set, but the database is not reachable at " + URL);
    }
    // A non-UTC JVM zone, so a value shifted by the default zone shows up as a wrong instant. pgjdbc sends the JVM zone
    // as the session TimeZone when it connects, so this has to be set before any connection is opened.
    originalTimeZone = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kolkata"));

    messenger = new TestMessenger();
    publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run", "pipeline");

    execute("CREATE TABLE " + parentTable + " (id INT PRIMARY KEY, name TEXT, ts TIMESTAMPTZ)",
        "INSERT INTO " + parentTable + " VALUES (1, 'a', '2023-01-01 00:00:00-04'), (2, 'b', NULL)",
        "CREATE TABLE " + childTable + " (child_id INT PRIMARY KEY, parent_id INT, child_ts TIMESTAMPTZ)",
        "INSERT INTO " + childTable + " VALUES (10, 1, '2023-01-01 00:00:00-04')");
    tablesToDrop.add(parentTable);
    tablesToDrop.add(childTable);
  }

  @After
  public void tearDown() throws Exception {
    if (originalTimeZone != null) {
      TimeZone.setDefault(originalTimeZone);
    }
    if (tablesToDrop.isEmpty()) {
      return;
    }
    try (Connection connection = connect(); Statement statement = connection.createStatement()) {
      for (String table : tablesToDrop) {
        statement.executeUpdate("DROP TABLE IF EXISTS " + table);
      }
    }
  }

  @Test
  public void testTimestamptzInPrimaryQuery() throws Exception {
    List<Document> docs = runConnector(connectorConfig("SELECT id, name, ts FROM " + parentTable + " ORDER BY id"));

    assertEquals(2, docs.size());
    assertEquals(EXPECTED, docs.get(0).getInstant("ts"));
    // a NULL timestamptz is skipped like any other NULL
    assertFalse(docs.get(1).has("ts"));
    assertEquals("b", docs.get(1).getString("name"));
  }

  @Test
  public void testTimestamptzInOtherSqls() throws Exception {
    Map<String, Object> config = connectorConfig("SELECT id, name FROM " + parentTable + " ORDER BY id");
    config.put("otherSqls", List.of("SELECT child_id, parent_id, child_ts FROM " + childTable + " ORDER BY parent_id"));
    config.put("otherJoinFields", List.of("parent_id"));

    List<Document> docs = runConnector(config);

    assertEquals(2, docs.size());
    assertEquals(1, docs.get(0).getChildren().size());
    assertEquals(EXPECTED, docs.get(0).getChildren().get(0).getInstant("child_ts"));
    assertFalse(docs.get(1).hasChildren());
  }

  @Test
  public void testTimestamptzInQueryDatabase() throws Exception {
    Map<String, Object> config = new HashMap<>();
    config.put("driver", DRIVER);
    config.put("connectionString", URL);
    config.put("jdbcUser", USER);
    config.put("jdbcPassword", PASSWORD);
    config.put("sql", "SELECT ts FROM " + parentTable + " WHERE id = ?");
    config.put("keyFields", List.of("lookup_id"));
    config.put("inputTypes", List.of("Integer"));
    config.put("fieldMapping", Map.of("ts", "ts"));
    Stage stage = StageFactory.of(QueryDatabase.class).get(config);

    Document doc = Document.create("doc");
    doc.setField("lookup_id", 1);
    try {
      stage.processDocument(doc);
    } finally {
      stage.stop();
    }

    assertEquals(EXPECTED, doc.getInstant("ts"));
  }

  // pgjdbc only uses a cursor with auto-commit off. While a cursor is open the backend is "idle in transaction"; a fully
  // buffered query has already finished and its backend is just "idle".
  @Test
  public void testFetchSizeStreamsAndPostSqlIsCommitted() throws Exception {
    String bigTable = "it_big_" + suffix;
    String bigChildTable = bigTable + "_child";
    String markerTable = "it_marker_" + suffix;
    tablesToDrop.addAll(List.of(bigTable, bigChildTable, markerTable));
    execute("CREATE TABLE " + bigTable + " AS SELECT g AS id FROM generate_series(1, 1000) g",
        "CREATE TABLE " + bigChildTable + " AS SELECT g AS parent_id FROM generate_series(1, 1000) g",
        "CREATE TABLE " + markerTable + " (done INT)");

    Map<String, Object> config = connectorConfig("SELECT id FROM " + bigTable + " ORDER BY id");
    config.put("fetchSize", 100);
    config.put("otherSqls", List.of("SELECT parent_id FROM " + bigChildTable + " ORDER BY parent_id"));
    config.put("otherJoinFields", List.of("parent_id"));
    config.put("postSql", "INSERT INTO " + markerTable + " VALUES (1)");

    List<String> statesAtFirstPublish = new ArrayList<>();
    messenger = new TestMessenger();
    publisher = new PublisherImpl(ConfigFactory.empty(), messenger, "run", "pipeline") {
      @Override
      public void publish(Document document) throws PublisherException {
        if (statesAtFirstPublish.isEmpty()) {
          statesAtFirstPublish.addAll(backendStates(bigTable));
        }
        super.publish(document);
      }
    };

    List<Document> docs = runConnector(config);

    assertEquals(List.of("idle in transaction", "idle in transaction"), statesAtFirstPublish);
    assertEquals(1000, docs.size());
    assertEquals(1, docs.get(999).getChildren().size());
    assertEquals(1, countRows(markerTable));
  }

  // states of the other backends whose current or last query mentions the table, sorted
  private List<String> backendStates(String table) {
    List<String> states = new ArrayList<>();
    try (Connection connection = connect();
        PreparedStatement statement = connection.prepareStatement(
            "SELECT state FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND query LIKE ? ORDER BY state")) {
      statement.setString(1, "%" + table + "%");
      try (ResultSet rs = statement.executeQuery()) {
        while (rs.next()) {
          states.add(rs.getString(1));
        }
      }
    } catch (SQLException e) {
      throw new RuntimeException(e);
    }
    return states;
  }

  private int countRows(String table) throws SQLException {
    try (Connection connection = connect();
        Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery("SELECT count(*) FROM " + table)) {
      rs.next();
      return rs.getInt(1);
    }
  }

  private Map<String, Object> connectorConfig(String sql) {
    Map<String, Object> config = new HashMap<>();
    config.put("name", "pg-it");
    config.put("pipeline", "pipeline");
    config.put("driver", DRIVER);
    config.put("connectionString", URL);
    config.put("jdbcUser", USER);
    config.put("jdbcPassword", PASSWORD);
    config.put("sql", sql);
    config.put("idField", "id");
    return config;
  }

  private List<Document> runConnector(Map<String, Object> config) throws Exception {
    DatabaseConnector connector = new DatabaseConnector(ConfigFactory.parseMap(config));
    try {
      connector.execute(publisher);
    } finally {
      connector.close();
    }
    return messenger.getDocsSentForProcessing();
  }

  private void execute(String... statements) throws SQLException {
    try (Connection connection = connect(); Statement statement = connection.createStatement()) {
      for (String sql : statements) {
        statement.execute(sql);
      }
    }
  }

  private static Connection connect() throws SQLException {
    return DriverManager.getConnection(URL, USER, PASSWORD);
  }

  private static boolean isReachable() {
    try (Connection connection = connect()) {
      return connection.isValid(5);
    } catch (SQLException e) {
      return false;
    }
  }
}
