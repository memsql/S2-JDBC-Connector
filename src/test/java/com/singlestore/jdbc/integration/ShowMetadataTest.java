// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2021-2026 SingleStore, Inc.

package com.singlestore.jdbc.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.singlestore.jdbc.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Checks that DatabaseMetaData with useInformationSchema=false (SHOW statements) returns the same
 * results as the default INFORMATION_SCHEMA based implementation.
 */
public class ShowMetadataTest extends Common {

  private static final String[] TABLES = {
    "show_meta_types", "show_meta_cs", "show_meta_alter", "show_meta_v"
  };

  @AfterAll
  public static void drop() throws SQLException {
    try (Statement stmt = sharedConn.createStatement()) {
      stmt.execute("DROP VIEW IF EXISTS show_meta_v");
      for (String t : TABLES) {
        if (!t.endsWith("_v")) stmt.execute("DROP TABLE IF EXISTS " + t);
      }
    }
  }

  @BeforeAll
  public static void init() throws SQLException {
    drop();
    boolean extendedTypes = minVersion(8, 7, 1);
    try (Statement stmt = sharedConn.createStatement()) {
      stmt.execute(
          createRowstore()
              + " TABLE show_meta_types ("
              + "id bigint unsigned auto_increment,"
              + " a tinyint(1) NOT NULL DEFAULT 1 COMMENT 'col comment',"
              + " a2 tinyint unsigned, b2 smallint unsigned, c2 mediumint unsigned,"
              + " b smallint, c mediumint, d int unsigned, d2 int(5), d3 bigint,"
              + " e float, e2 float(7,2), f double, f2 double(10,4), f3 real,"
              + " g decimal(10,3), g2 decimal, h bit(5), h2 bit,"
              + " i date, j datetime, k datetime(6), l time, m time(6),"
              + " n timestamp(6) DEFAULT '2000-01-01 00:00:00', o year,"
              + " p char(10), p2 char, q varchar(20) DEFAULT 'x''y',"
              + " q2 varchar(10) COLLATE utf8mb4_general_ci, r binary(4), s varbinary(30),"
              + " t tinytext, u text, u2 text COLLATE utf8_general_ci, v mediumtext,"
              + " w longtext, x tinyblob, y blob, z mediumblob, aa longblob, bb json,"
              + " cc enum('x','yy','a''b'), dd set('a','bb','ccc'),"
              + (extendedTypes ? " ee vector(3), ee2 vector(4, I8), ff bson," : "")
              + " geo geography, geop geographypoint,"
              + " empty_def varchar(5) NOT NULL DEFAULT '', no_def varchar(5) NOT NULL,"
              + " gg AS d + 1 PERSISTED int,"
              + " PRIMARY KEY (id, b), KEY idx_c (c), UNIQUE KEY uq (id, b, d), SHARD KEY (id))"
              + " COMMENT 'table comment'");
      stmt.execute(
          "CREATE TABLE show_meta_cs (Mixed_Case int, `back``tick` varchar(5), SORT KEY"
              + " (Mixed_Case), KEY (`back``tick`) USING HASH)");
      stmt.execute("CREATE TABLE show_meta_alter (id int, v varchar(10), SORT KEY (id))");
      stmt.execute("CREATE VIEW show_meta_v AS SELECT id, a FROM show_meta_types");
    }
  }

  private static List<List<String>> rows(ResultSet rs, String... ignoredColumns)
      throws SQLException {
    List<String> ignored = Arrays.asList(ignoredColumns);
    ResultSetMetaData meta = rs.getMetaData();
    List<List<String>> rows = new ArrayList<>();
    List<String> header = new ArrayList<>();
    for (int i = 1; i <= meta.getColumnCount(); i++) header.add(meta.getColumnLabel(i));
    rows.add(header);
    while (rs.next()) {
      List<String> row = new ArrayList<>();
      for (int i = 1; i <= meta.getColumnCount(); i++) {
        row.add(ignored.contains(meta.getColumnLabel(i)) ? "<ignored>" : rs.getString(i));
      }
      rows.add(row);
    }
    return rows;
  }

  private interface MetaCall {
    ResultSet call(DatabaseMetaData meta) throws SQLException;
  }

  private static void assertSame(String options, MetaCall call, String... ignoredColumns)
      throws SQLException {
    String sep = options.isEmpty() ? "" : "&";
    try (Connection is = createCon(options + sep + "useInformationSchema=true");
        Connection show = createCon(options + sep + "useInformationSchema=false")) {
      List<List<String>> expected = rows(call.call(is.getMetaData()), ignoredColumns);
      List<List<String>> actual = rows(call.call(show.getMetaData()), ignoredColumns);
      assertTrue(expected.size() > 1, "expected at least one row");
      assertEquals(expected.get(0), actual.get(0), "column labels");
      assertEquals(expected.size(), actual.size(), "row count");
      for (int i = 1; i < expected.size(); i++) {
        assertEquals(expected.get(i), actual.get(i), "row " + i + " (" + options + ")");
      }
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        "tinyInt1isBit=false",
        "transformedBitIsBoolean=true",
        "yearIsDateType=false",
        "enableExtendedDataTypes=true",
        "enableExtendedDataTypes=true&vectorExtendedMetadata=true",
        "vectorTypeOutputFormat=BINARY"
      })
  public void getColumns(String options) throws SQLException {
    String db = sharedConn.getCatalog();
    assertSame(options, m -> m.getColumns(db, null, "show_meta_types", null));
    assertSame(options, m -> m.getColumns(db, null, "show\\_meta%", null));
    assertSame(options, m -> m.getColumns("", null, "show_meta_types", "q%"));
    assertSame(options, m -> m.getColumns(db, null, "show_meta_types", "Q2"));
    assertSame(options, m -> m.getColumns(db, null, "show_meta_cs", "back`tick"));
    assertSame(options, m -> m.getColumns(db, null, "show_meta_v", null));
  }

  @Test
  public void getTables() throws SQLException {
    String db = sharedConn.getCatalog();
    // SHOW FULL TABLES has no table comment
    assertSame("", m -> m.getTables(db, null, "show\\_meta%", null), "REMARKS");
    assertSame("", m -> m.getTables(db, null, "show_meta_types", null), "REMARKS");
    assertSame("", m -> m.getTables(db, null, "show\\_meta%", new String[] {"TABLE"}), "REMARKS");
    assertSame("", m -> m.getTables(db, null, "show\\_meta%", new String[] {"VIEW"}), "REMARKS");
    assertSame("", m -> m.getTables("", null, "show_meta%", null), "REMARKS");
    assertSame("", m -> m.getTables("information_schema", null, "TABLE%", null), "REMARKS");
    assertSame(
        "",
        m -> m.getTables("information_schema", null, "TABLE%", new String[] {"VIEW"}),
        "REMARKS");

    try (Connection show = createCon("useInformationSchema=false")) {
      ResultSet rs = show.getMetaData().getTables(db, null, "show_meta_types", null);
      assertTrue(rs.next());
      assertEquals("TABLE", rs.getString("TABLE_TYPE"));
      assertEquals("", rs.getString("REMARKS"));
      assertFalse(rs.next());

      rs = show.getMetaData().getTables("unknown_database_xyz", null, null, null);
      assertFalse(rs.next());
      rs = show.getMetaData().getTables(db, null, "unknown_table_xyz", null);
      assertFalse(rs.next());
    }
  }

  @Test
  public void getPrimaryKeys() throws SQLException {
    String db = sharedConn.getCatalog();
    assertSame("", m -> m.getPrimaryKeys(db, null, "show_meta_types"));
    assertSame("", m -> m.getPrimaryKeys(null, null, "show_meta_types"));
    try (Connection show = createCon("useInformationSchema=false")) {
      ResultSet rs = show.getMetaData().getPrimaryKeys(db, null, "show_meta_types");
      assertTrue(rs.next());
      assertEquals("b", rs.getString("COLUMN_NAME"));
      assertEquals(2, rs.getShort("KEY_SEQ"));
      assertEquals("PRIMARY", rs.getString("PK_NAME"));
      assertTrue(rs.next());
      assertEquals("id", rs.getString("COLUMN_NAME"));
      assertEquals(1, rs.getShort("KEY_SEQ"));
      assertFalse(rs.next());
      rs = show.getMetaData().getPrimaryKeys(db, null, "show_meta_cs");
      assertFalse(rs.next());
    }
  }

  @Test
  public void getIndexInfo() throws SQLException {
    String db = sharedConn.getCatalog();
    // ASC_OR_DESC (COLLATION) and CARDINALITY differ between SHOW INDEX and
    // INFORMATION_SCHEMA.STATISTICS
    String[] ignored = {"ASC_OR_DESC", "CARDINALITY"};
    assertSame("", m -> m.getIndexInfo(db, null, "show_meta_types", false, false), ignored);
    assertSame("", m -> m.getIndexInfo(db, null, "show_meta_types", true, false), ignored);
    assertSame("", m -> m.getIndexInfo(db, null, "show_meta_cs", false, false), ignored);
    try (Connection show = createCon("useInformationSchema=false")) {
      ResultSet rs = show.getMetaData().getIndexInfo(db, null, "show_meta_types", true, false);
      int count = 0;
      while (rs.next()) {
        count++;
        assertFalse(rs.getBoolean("NON_UNIQUE"));
        assertEquals(DatabaseMetaData.tableIndexOther, rs.getShort("TYPE"));
        assertNull(rs.getString("PAGES"));
      }
      assertEquals(5, count); // PRIMARY (id, b) + uq (id, b, d)
    }
  }

  /**
   * INFORMATION_SCHEMA omits a table on the master aggregator while an online ALTER TABLE on it
   * commits. SHOW based metadata must keep returning the table.
   */
  @Test
  public void tableVisibleDuringOnlineAlter() throws Exception {
    String db = sharedConn.getCatalog();
    try (Statement stmt = sharedConn.createStatement()) {
      stmt.execute("INSERT INTO show_meta_alter VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    }
    AtomicBoolean stop = new AtomicBoolean(false);
    AtomicReference<Throwable> alterError = new AtomicReference<>();
    Thread alter =
        new Thread(
            () -> {
              try (Connection con = createCon("");
                  Statement stmt = con.createStatement()) {
                for (int i = 0; !stop.get() && i < 40; i++) {
                  stmt.execute("ALTER TABLE show_meta_alter ADD COLUMN extra int");
                  stmt.execute("ALTER TABLE show_meta_alter DROP COLUMN extra");
                }
              } catch (Throwable t) {
                alterError.set(t);
              } finally {
                stop.set(true);
              }
            });
    try (Connection show = createCon("useInformationSchema=false")) {
      DatabaseMetaData meta = show.getMetaData();
      alter.start();
      int iterations = 0;
      while (!stop.get()) {
        iterations++;
        try (ResultSet rs = meta.getTables(db, null, "show_meta_alter", null)) {
          assertTrue(rs.next(), "getTables missed the table, iteration " + iterations);
        }
        try (ResultSet rs = meta.getColumns(db, null, "show_meta_alter", "id")) {
          assertTrue(rs.next(), "getColumns missed the table, iteration " + iterations);
        }
        try (ResultSet rs = meta.getIndexInfo(db, null, "show_meta_alter", false, false)) {
          assertTrue(rs.next(), "getIndexInfo missed the table, iteration " + iterations);
        }
      }
    } finally {
      stop.set(true);
      alter.join();
    }
    assertNull(alterError.get());
  }
}
