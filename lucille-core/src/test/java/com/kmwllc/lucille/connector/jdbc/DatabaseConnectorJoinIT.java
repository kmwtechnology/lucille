package com.kmwllc.lucille.connector.jdbc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assume.assumeTrue;

import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.PublisherImpl;
import com.kmwllc.lucille.message.TestMessenger;
import com.typesafe.config.ConfigFactory;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Runs a {@link DatabaseConnector} join against a live server, buffered and streaming. Drivers differ in what a
 * streaming ResultSet supports, which the H2 unit tests can't reproduce.
 *
 * <p>Set {@code JOIN_IT_URL} to a PostgreSQL, MySQL or MariaDB JDBC URL to run it, plus {@code JOIN_IT_USER} and
 * {@code JOIN_IT_PASSWORD} (default empty). Every test is skipped when {@code JOIN_IT_URL} is unset and fails when it is
 * set but the server can't be reached. CI runs it against all three in the nightly {@code state-db} job; see
 * {@code .github/workflows/smoketests.yml}.
 */
public class DatabaseConnectorJoinIT {

  private static final String URL = System.getenv("JOIN_IT_URL");
  private static final String USER = System.getenv().getOrDefault("JOIN_IT_USER", "");
  private static final String PASSWORD = System.getenv().getOrDefault("JOIN_IT_PASSWORD", "");

  private final String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
  private final String parentTable = "it_join_parent_" + suffix;
  private final String childTable = "it_join_child_" + suffix;

  @Before
  public void setUp() throws Exception {
    assumeTrue("JOIN_IT_URL is not set", URL != null);
    // parent 3 has no children; children 14 (no such parent), 17 (NULL) and 18 (after the last parent) are orphans
    execute("CREATE TABLE " + parentTable + " (id INT PRIMARY KEY)",
        "INSERT INTO " + parentTable + " VALUES (1), (2), (3), (5), (6)",
        "CREATE TABLE " + childTable + " (child_id INT PRIMARY KEY, parent_id INT)",
        "INSERT INTO " + childTable
            + " VALUES (10, 1), (11, 1), (12, 2), (13, 2), (14, 4), (15, 5), (16, 6), (17, NULL), (18, 7)");
  }

  @After
  public void tearDown() throws Exception {
    if (URL != null) {
      execute("DROP TABLE IF EXISTS " + parentTable, "DROP TABLE IF EXISTS " + childTable);
    }
  }

  @Test
  public void testJoinWithoutFetchSize() throws Exception {
    assertJoinKeepsEveryChild(null);
  }

  @Test
  public void testJoinWithFetchSizeOne() throws Exception {
    assertJoinKeepsEveryChild(1);
  }

  @Test
  public void testJoinWithFetchSizeLargerThanResult() throws Exception {
    assertJoinKeepsEveryChild(100);
  }

  /** The value MySQL needs to stream; other drivers reject it or don't support joins with it. */
  @Test
  public void testJoinWithMySqlStreamingFetchSize() throws Exception {
    assumeTrue("not MySQL", URL.startsWith("jdbc:mysql:"));
    assertJoinKeepsEveryChild(Integer.MIN_VALUE);
  }

  // Joins the child table twice, so that several child result sets are open at once.
  private void assertJoinKeepsEveryChild(Integer fetchSize) throws Exception {
    String childSql = "SELECT child_id, parent_id FROM " + childTable + " ORDER BY parent_id, child_id";
    Map<String, Object> config = new HashMap<>();
    config.put("name", "join-it");
    config.put("pipeline", "pipeline");
    config.put("driver", driver());
    config.put("connectionString", URL);
    config.put("jdbcUser", USER);
    config.put("jdbcPassword", PASSWORD);
    config.put("sql", "SELECT id FROM " + parentTable + " ORDER BY id");
    config.put("idField", "id");
    config.put("otherSqls", List.of(childSql, childSql));
    config.put("otherJoinFields", List.of("parent_id", "parent_id"));
    if (fetchSize != null) {
      config.put("fetchSize", fetchSize);
    }

    TestMessenger messenger = new TestMessenger();
    DatabaseConnector connector = new DatabaseConnector(ConfigFactory.parseMap(config));
    try {
      connector.execute(new PublisherImpl(ConfigFactory.empty(), messenger, "run", "pipeline"));
    } finally {
      connector.close();
    }

    Map<String, List<Integer>> childIds = new HashMap<>();
    for (Document doc : messenger.getDocsSentForProcessing()) {
      List<Integer> ids = new ArrayList<>();
      if (doc.hasChildren()) {
        doc.getChildren().forEach(child -> ids.add(child.getInt("child_id")));
      }
      childIds.put(doc.getId(), ids);
    }
    assertEquals(Map.of(
        "1", List.of(10, 11, 10, 11),
        "2", List.of(12, 13, 12, 13),
        "3", List.of(),
        "5", List.of(15, 15),
        "6", List.of(16, 16)), childIds);
  }

  private static String driver() {
    if (URL.startsWith("jdbc:postgresql:")) {
      return "org.postgresql.Driver";
    }
    if (URL.startsWith("jdbc:mysql:")) {
      return "com.mysql.cj.jdbc.Driver";
    }
    if (URL.startsWith("jdbc:mariadb:")) {
      return "org.mariadb.jdbc.Driver";
    }
    throw new IllegalArgumentException("JOIN_IT_URL must be a PostgreSQL, MySQL or MariaDB URL");
  }

  private static void execute(String... statements) throws SQLException {
    try (Connection connection = DriverManager.getConnection(URL, USER, PASSWORD);
        Statement statement = connection.createStatement()) {
      for (String sql : statements) {
        statement.execute(sql);
      }
    }
  }
}
