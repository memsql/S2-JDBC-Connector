// SPDX-License-Identifier: LGPL-2.1-or-later
// Copyright (c) 2021-2026 SingleStore, Inc.

package com.singlestore.jdbc;

import com.singlestore.jdbc.client.DataType;
import com.singlestore.jdbc.client.result.CompleteResult;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * DatabaseMetaData implementation of {@code getTables}, {@code getColumns}, {@code getPrimaryKeys}
 * and {@code getIndexInfo} based on SHOW statements instead of INFORMATION_SCHEMA. Used when option
 * {@code useInformationSchema=false} is set.
 *
 * <p>INFORMATION_SCHEMA views omit a table on the master aggregator while an online ALTER TABLE on
 * it is committing, whereas {@code SHOW FULL TABLES}, {@code SHOW FULL COLUMNS} and {@code SHOW
 * INDEX} keep returning it. The result sets produced here have the same columns, and as far as
 * possible the same values, as the INFORMATION_SCHEMA based implementation in {@link
 * DatabaseMetaData}. Known differences:
 *
 * <ul>
 *   <li>{@code getTables}: REMARKS is always empty, since SHOW FULL TABLES does not return the
 *       table comment.
 *   <li>{@code getIndexInfo}: ASC_OR_DESC and CARDINALITY are the values returned by SHOW INDEX.
 *   <li>{@code getColumns}: COLUMN_DEF is the value returned by SHOW FULL COLUMNS (for example
 *       {@code CURRENT_TIMESTAMP(6)} instead of {@code CURRENT_TIMESTAMP}).
 * </ul>
 */
final class ShowMetaData {

  private static final String[] TABLES_COLUMNS = {
    "TABLE_CAT",
    "TABLE_SCHEM",
    "TABLE_NAME",
    "TABLE_TYPE",
    "REMARKS",
    "TYPE_CAT",
    "TYPE_SCHEM",
    "TYPE_NAME",
    "SELF_REFERENCING_COL_NAME",
    "REF_GENERATION"
  };
  private static final DataType[] TABLES_TYPES = {
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR
  };

  private static final String[] COLUMNS_COLUMNS = {
    "TABLE_CAT",
    "TABLE_SCHEM",
    "TABLE_NAME",
    "COLUMN_NAME",
    "DATA_TYPE",
    "TYPE_NAME",
    "COLUMN_SIZE",
    "BUFFER_LENGTH",
    "DECIMAL_DIGITS",
    "NUM_PREC_RADIX",
    "NULLABLE",
    "REMARKS",
    "COLUMN_DEF",
    "SQL_DATA_TYPE",
    "SQL_DATETIME_SUB",
    "CHAR_OCTET_LENGTH",
    "ORDINAL_POSITION",
    "IS_NULLABLE",
    "SCOPE_CATALOG",
    "SCOPE_SCHEMA",
    "SCOPE_TABLE",
    "SOURCE_DATA_TYPE",
    "IS_AUTOINCREMENT",
    "IS_GENERATEDCOLUMN"
  };
  private static final DataType[] COLUMNS_TYPES = {
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.INT,
    DataType.VARCHAR,
    DataType.BIGINT,
    DataType.INT,
    DataType.BIGINT,
    DataType.INT,
    DataType.INT,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.INT,
    DataType.INT,
    DataType.BIGINT,
    DataType.BIGINT,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.SMALLINT,
    DataType.VARCHAR,
    DataType.VARCHAR
  };

  private static final String[] PK_COLUMNS = {
    "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "KEY_SEQ", "PK_NAME"
  };
  private static final DataType[] PK_TYPES = {
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.BIGINT,
    DataType.VARCHAR
  };

  private static final String[] INDEX_COLUMNS = {
    "TABLE_CAT",
    "TABLE_SCHEM",
    "TABLE_NAME",
    "NON_UNIQUE",
    "INDEX_QUALIFIER",
    "INDEX_NAME",
    "TYPE",
    "ORDINAL_POSITION",
    "COLUMN_NAME",
    "ASC_OR_DESC",
    "CARDINALITY",
    "PAGES",
    "FILTER_CONDITION"
  };
  private static final DataType[] INDEX_TYPES = {
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.BIGINT,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.INT,
    DataType.BIGINT,
    DataType.VARCHAR,
    DataType.VARCHAR,
    DataType.BIGINT,
    DataType.NULL,
    DataType.NULL
  };

  /**
   * Name ordering of INFORMATION_SCHEMA ORDER BY: case insensitive collation, which compares upper
   * case forms (so "TABLES" sorts before "TABLE_CONSTRAINTS").
   */
  private static final Comparator<String> NAME_ORDER =
      Comparator.nullsFirst(
          Comparator.<String, String>comparing(n -> n.toUpperCase(Locale.ROOT))
              .thenComparing(Comparator.naturalOrder()));

  // server error codes for objects that disappear between two SHOW statements
  private static final int ER_BAD_DB_ERROR = 1049;
  private static final int ER_NO_SUCH_TABLE = 1146;

  private final Connection connection;
  private final Configuration conf;

  ShowMetaData(Connection connection, Configuration conf) {
    this.connection = connection;
    this.conf = conf;
  }

  /** Same as {@link DatabaseMetaData#getTables}, using SHOW FULL TABLES. */
  ResultSet getTables(String catalog, String tableNamePattern, String[] types) throws SQLException {
    Set<String> typeFilter = null;
    if (types != null) {
      for (String s : types) {
        if (s == null) continue;
        if (typeFilter == null) typeFilter = new LinkedHashSet<>();
        switch (s) {
          case "TABLE":
            typeFilter.add("BASE TABLE");
            break;
          case "VIEW":
            typeFilter.add("information_schema".equalsIgnoreCase(catalog) ? "SYSTEM VIEW" : "VIEW");
            break;
          default:
            typeFilter.add(s);
            break;
        }
      }
    }

    List<String[]> rows = new ArrayList<>();
    for (String db : databases(catalog)) {
      for (String[] table : tables(db, tableNamePattern)) {
        if (typeFilter != null && !containsIgnoreCase(typeFilter, table[1])) continue;
        rows.add(
            new String[] {
              db, null, table[0], jdbcTableType(table[1]), "", null, null, null, null, null
            });
      }
    }
    rows.sort(
        Comparator.<String[], String>comparing(r -> r[3], NAME_ORDER)
            .thenComparing(r -> r[0], NAME_ORDER)
            .thenComparing(r -> r[2], NAME_ORDER));
    return result(TABLES_COLUMNS, TABLES_TYPES, rows);
  }

  /** Same as {@link DatabaseMetaData#getColumns}, using SHOW FULL COLUMNS. */
  ResultSet getColumns(
      String catalog,
      String tableNamePattern,
      String columnNamePattern,
      boolean extendedTypesEnabled,
      boolean binaryVectorOutput)
      throws SQLException {
    Pattern columnFilter = columnPattern(columnNamePattern);
    List<String[]> rows = new ArrayList<>();
    for (String db : databases(catalog)) {
      for (String[] table : tables(db, tableNamePattern)) {
        List<String[]> columns =
            query(
                "SHOW FULL COLUMNS FROM "
                    + quoteIdentifier(table[0])
                    + " FROM "
                    + quoteIdentifier(db));
        if (columns == null) continue;
        int ordinal = 0;
        for (String[] col : columns) {
          ordinal++;
          // SHOW FULL COLUMNS: Field, Type, Collation, Null, Key, Default, Extra, Privileges,
          // Comment
          if (columnFilter != null && !columnFilter.matcher(col[0]).matches()) continue;
          rows.add(
              columnRow(
                  db,
                  table[0],
                  col[0],
                  col[1],
                  col[2],
                  col[3],
                  col[5],
                  col[6],
                  col[8],
                  ordinal,
                  extendedTypesEnabled,
                  binaryVectorOutput));
        }
      }
    }
    rows.sort(
        Comparator.<String[], String>comparing(r -> r[0], NAME_ORDER)
            .thenComparing(r -> r[2], NAME_ORDER)
            .thenComparingLong(r -> Long.parseLong(r[16])));
    return result(COLUMNS_COLUMNS, COLUMNS_TYPES, rows);
  }

  /** Same as {@link DatabaseMetaData#getPrimaryKeys}, using SHOW INDEX. */
  ResultSet getPrimaryKeys(String catalog, String table) throws SQLException {
    List<String[]> rows = new ArrayList<>();
    Set<String> seen = new LinkedHashSet<>();
    for (String db : databases(catalog)) {
      for (String[] idx : indexes(db, table)) {
        if (!"PRIMARY".equals(idx[3])) continue;
        if (seen.add(String.join("\u0000", db, idx[1], idx[5], idx[4]))) {
          rows.add(new String[] {db, null, idx[1], idx[5], idx[4], idx[3]});
        }
      }
    }
    rows.sort(Comparator.<String[], String>comparing(r -> r[3], NAME_ORDER));
    return result(PK_COLUMNS, PK_TYPES, rows);
  }

  /** Same as {@link DatabaseMetaData#getIndexInfo}, using SHOW INDEX. */
  ResultSet getIndexInfo(String catalog, String table, boolean unique) throws SQLException {
    List<String[]> rows = new ArrayList<>();
    for (String db : databases(catalog)) {
      for (String[] idx : indexes(db, table)) {
        if (unique && !"0".equals(idx[2])) continue;
        rows.add(
            new String[] {
              db,
              null,
              idx[1],
              idx[2],
              db,
              idx[3],
              String.valueOf(java.sql.DatabaseMetaData.tableIndexOther),
              idx[4],
              idx[5],
              idx[6],
              idx[7],
              null,
              null
            });
      }
    }
    rows.sort(
        Comparator.<String[]>comparingLong(r -> Long.parseLong(r[3]))
            .thenComparing(r -> r[5], NAME_ORDER)
            .thenComparingLong(r -> Long.parseLong(r[7])));
    return result(INDEX_COLUMNS, INDEX_TYPES, rows);
  }

  /**
   * SHOW INDEX rows of all base tables matching the pattern in a database, each prefixed with the
   * database name: {db, Table, Non_unique, Key_name, Seq_in_index, Column_name, Collation,
   * Cardinality}.
   */
  private List<String[]> indexes(String db, String tableNamePattern) throws SQLException {
    List<String[]> result = new ArrayList<>();
    for (String[] table : tables(db, tableNamePattern)) {
      // views and system views have no indexes (and INFORMATION_SCHEMA.STATISTICS has no rows
      // for them)
      if (!"BASE TABLE".equalsIgnoreCase(table[1])) continue;
      List<String[]> idx =
          query("SHOW INDEX FROM " + quoteIdentifier(table[0]) + " FROM " + quoteIdentifier(db));
      if (idx == null) continue;
      for (String[] r : idx) {
        result.add(new String[] {db, r[0], r[1], r[2], r[3], r[4], r[5], r[6]});
      }
    }
    return result;
  }

  /**
   * Databases matching the catalog argument, following the same rules as the INFORMATION_SCHEMA
   * implementation: null (unless nullDatabaseMeansCurrent) or "%" matches every database, "" (or
   * null with nullDatabaseMeansCurrent) matches the current database, an exact name (no {@code %}
   * or {@code _}) uses equality, otherwise LIKE.
   */
  private List<String> databases(String catalog) throws SQLException {
    List<String> dbs = new ArrayList<>();
    String sql;
    boolean exact = false;
    if ((catalog == null && !conf.nullDatabaseMeansCurrent()) || "%".equals(catalog)) {
      sql = "SHOW DATABASES";
    } else if (catalog == null || catalog.isEmpty()) {
      String current = connection.getCatalog();
      if (current != null) {
        dbs.add(current);
        return dbs;
      }
      sql = "SHOW DATABASES";
    } else if (catalog.indexOf('%') == -1 && catalog.indexOf('_') == -1) {
      // Exact name: SHOW ... LIKE would treat '\' as an escape, so list and compare with '='
      exact = true;
      sql = "SHOW DATABASES";
    } else {
      sql = "SHOW DATABASES LIKE '" + DatabaseMetaData.escapeString(catalog) + "'";
    }
    List<String[]> rows = query(sql);
    if (rows != null) {
      for (String[] r : rows) {
        if (exact && !r[0].equals(catalog)) continue;
        dbs.add(r[0]);
      }
    }
    return dbs;
  }

  /** Tables of a database matching the pattern, as {name, SHOW FULL TABLES Table_type}. */
  private List<String[]> tables(String db, String tableNamePattern) throws SQLException {
    StringBuilder sb = new StringBuilder("SHOW FULL TABLES FROM ").append(quoteIdentifier(db));
    boolean exact =
        tableNamePattern != null
            && !"%".equals(tableNamePattern)
            && tableNamePattern.indexOf('%') == -1
            && tableNamePattern.indexOf('_') == -1;
    if (tableNamePattern != null && !"%".equals(tableNamePattern) && !exact) {
      sb.append(" LIKE '").append(DatabaseMetaData.escapeString(tableNamePattern)).append("'");
    }
    // Exact name: avoid LIKE (backslash is an escape; case must follow table_name_case_sensitivity)
    List<String[]> rows = query(sb.toString());
    List<String[]> tables = new ArrayList<>();
    if (rows != null) {
      boolean mixedCase = exact && connection.getTableNameCaseSensitivity();
      for (String[] r : rows) {
        if (exact
            && !(mixedCase
                ? r[0].equals(tableNamePattern)
                : r[0].equalsIgnoreCase(tableNamePattern))) {
          continue;
        }
        tables.add(new String[] {r[0], r[1]});
      }
    }
    return tables;
  }

  /**
   * Executes a SHOW statement and returns all rows as strings. Returns null if the database or
   * table no longer exists (it may have been dropped since it was listed).
   */
  private List<String[]> query(String sql) throws SQLException {
    try (Statement stmt = connection.createStatement();
        ResultSet rs = stmt.executeQuery(sql)) {
      int columnCount = rs.getMetaData().getColumnCount();
      List<String[]> rows = new ArrayList<>();
      while (rs.next()) {
        String[] row = new String[columnCount];
        for (int i = 0; i < columnCount; i++) row[i] = rs.getString(i + 1);
        rows.add(row);
      }
      return rows;
    } catch (SQLException e) {
      if (e.getErrorCode() == ER_BAD_DB_ERROR || e.getErrorCode() == ER_NO_SUCH_TABLE) {
        return null;
      }
      throw e;
    }
  }

  private ResultSet result(String[] columns, DataType[] types, List<String[]> rows) {
    return CompleteResult.createResultSet(
        columns,
        types,
        rows.toArray(new String[0][]),
        connection.getContext(),
        0,
        ResultSet.TYPE_SCROLL_INSENSITIVE);
  }

  private static boolean containsIgnoreCase(Set<String> set, String value) {
    for (String s : set) {
      if (s.equalsIgnoreCase(value)) return true;
    }
    return false;
  }

  static String quoteIdentifier(String identifier) {
    return "`" + identifier.replace("`", "``") + "`";
  }

  /** Maps a SHOW FULL TABLES Table_type to the JDBC TABLE_TYPE. */
  static String jdbcTableType(String tableType) {
    if ("BASE TABLE".equalsIgnoreCase(tableType)) return "TABLE";
    if ("SYSTEM VIEW".equalsIgnoreCase(tableType)) return "VIEW";
    return tableType;
  }

  /**
   * Converts a column name pattern to a regular expression with the same semantics as the
   * INFORMATION_SCHEMA implementation: '=' (case insensitive) when there is no wildcard, LIKE with
   * '\' as escape character otherwise. Returns null when every column matches.
   */
  static Pattern columnPattern(String pattern) {
    if (pattern == null || "%".equals(pattern)) return null;
    int flags = Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE | Pattern.DOTALL;
    if (pattern.indexOf('%') == -1 && pattern.indexOf('_') == -1) {
      return Pattern.compile(Pattern.quote(pattern), flags);
    }
    StringBuilder regex = new StringBuilder();
    StringBuilder literal = new StringBuilder();
    for (int i = 0; i < pattern.length(); i++) {
      char c = pattern.charAt(i);
      if (c == '\\' && i + 1 < pattern.length()) {
        literal.append(pattern.charAt(++i));
      } else if (c == '%' || c == '_') {
        if (literal.length() > 0) {
          regex.append(Pattern.quote(literal.toString()));
          literal.setLength(0);
        }
        regex.append(c == '%' ? ".*" : ".");
      } else {
        literal.append(c);
      }
    }
    if (literal.length() > 0) regex.append(Pattern.quote(literal.toString()));
    return Pattern.compile(regex.toString(), flags);
  }

  /**
   * Builds a getColumns row from a SHOW FULL COLUMNS row. Mirrors the SQL expressions of the
   * INFORMATION_SCHEMA implementation in {@link DatabaseMetaData#getColumns}.
   */
  String[] columnRow(
      String db,
      String table,
      String field,
      String columnType,
      String collation,
      String isNullable,
      String columnDefault,
      String extra,
      String comment,
      int ordinal,
      boolean extendedTypesEnabled,
      boolean binaryVectorOutput) {
    ColumnType t = ColumnType.parse(columnType, collation);
    Long numericScale = t.numericScale;
    String decimalDigits;
    if ("year".equals(t.dataType)) {
      decimalDigits = conf.yearIsDateType() ? toStr(numericScale) : "0";
    } else if ("tinyint".equals(t.dataType)) {
      decimalDigits = conf.tinyInt1isBit() ? "0" : toStr(numericScale);
    } else {
      decimalDigits = toStr(numericScale);
    }
    String generated = extra == null ? "" : extra.toUpperCase(Locale.ROOT);
    return new String[] {
      db,
      null,
      table,
      field,
      String.valueOf(jdbcType(t, extendedTypesEnabled, binaryVectorOutput)),
      typeName(t, extendedTypesEnabled, binaryVectorOutput),
      toStr(columnSize(t)),
      "65535",
      decimalDigits,
      "10",
      "YES".equalsIgnoreCase(isNullable) ? "1" : "0",
      comment,
      columnDefault,
      "0",
      "0",
      toStr(least(t.characterOctetLength)),
      String.valueOf(ordinal),
      isNullable,
      null,
      null,
      null,
      null,
      "auto_increment".equalsIgnoreCase(extra) ? "YES" : "NO",
      ("VIRTUAL".equals(generated)
              || "PERSISTENT".equals(generated)
              || "VIRTUAL GENERATED".equals(generated)
              || "STORED GENERATED".equals(generated)
              || "COMPUTED".equals(generated))
          ? "YES"
          : "NO"
    };
  }

  private static String toStr(Long value) {
    return value == null ? null : value.toString();
  }

  private static Long least(Long value) {
    return value == null ? null : Math.min(value, Integer.MAX_VALUE);
  }

  private static boolean startsWithIgnoreCase(String value, String prefix) {
    return value.regionMatches(true, 0, prefix, 0, prefix.length());
  }

  /** COLUMN_SIZE, see DatabaseMetaData#getColumns. */
  static Long columnSize(ColumnType t) {
    switch (t.dataType) {
      case "time":
        return startsWithIgnoreCase(t.columnType, "time(6)") ? 17L : 10L;
      case "date":
        return 10L;
      case "datetime":
        return startsWithIgnoreCase(t.columnType, "datetime(6)") ? 26L : 19L;
      case "timestamp":
        return startsWithIgnoreCase(t.columnType, "timestamp(6)") ? 26L : 19L;
      case "year":
        return 4L;
      case "json":
      case "bson":
      case "vector":
        return (long) Integer.MAX_VALUE;
      case "tinytext":
      case "text":
      case "mediumtext":
        return t.characterOctetLength;
      case "longtext":
        return least(t.characterOctetLength);
      default:
        return t.numericPrecision != null ? t.numericPrecision : least(t.characterMaximumLength);
    }
  }

  /** DATA_TYPE, see DatabaseMetaData#dataTypeClause. */
  int jdbcType(ColumnType t, boolean extendedTypesEnabled, boolean binaryVectorOutput) {
    boolean binaryCharset = "binary".equalsIgnoreCase(t.characterSetName);
    switch (t.dataType) {
      case "bit":
        return Types.BIT;
      case "tinyblob":
        return Types.VARBINARY;
      case "mediumblob":
      case "longblob":
      case "blob":
        return Types.LONGVARBINARY;
      case "tinytext":
        return binaryCharset ? Types.VARBINARY : Types.VARCHAR;
      case "mediumtext":
      case "longtext":
      case "text":
        return binaryCharset ? Types.LONGVARBINARY : Types.LONGVARCHAR;
      case "json":
        return Types.LONGVARCHAR;
      case "date":
        return Types.DATE;
      case "datetime":
      case "timestamp":
        return Types.TIMESTAMP;
      case "decimal":
        return Types.DECIMAL;
      case "double":
        return Types.DOUBLE;
      case "enum":
      case "set":
        return Types.VARCHAR;
      case "float":
        return Types.REAL;
      case "int":
      case "mediumint":
        return Types.INTEGER;
      case "bigint":
        return Types.BIGINT;
      case "null":
        return Types.NULL;
      case "smallint":
        return Types.SMALLINT;
      case "varchar":
        return binaryCharset ? Types.VARBINARY : Types.VARCHAR;
      case "varbinary":
        return Types.VARBINARY;
      case "char":
        return Types.CHAR;
      case "binary":
        return Types.BINARY;
      case "time":
        return Types.TIME;
      case "tinyint":
        if (conf.tinyInt1isBit() && startsWithIgnoreCase(t.columnType, "tinyint")) {
          return conf.transformedBitIsBoolean() ? Types.BOOLEAN : Types.BIT;
        }
        return Types.TINYINT;
      case "vector":
        if (extendedTypesEnabled) return Types.OTHER;
        return binaryVectorOutput ? Types.VARBINARY : Types.VARCHAR;
      case "bson":
        return Types.LONGVARBINARY;
      case "year":
        return conf.yearIsDateType() ? Types.DATE : Types.SMALLINT;
      default:
        return Types.OTHER;
    }
  }

  /** TYPE_NAME, see DatabaseMetaData#DataTypeClause. */
  String typeName(ColumnType t, boolean extendedTypesEnabled, boolean binaryVectorOutput) {
    String upper = t.columnType.toUpperCase(Locale.ROOT);
    if (!extendedTypesEnabled) {
      if ("vector".equals(t.dataType)) return binaryVectorOutput ? "VARBINARY" : "VARCHAR";
      if ("bson".equals(t.dataType)) return "LONGBLOB";
    } else if (conf.vectorExtendedMetadata() && "vector".equals(t.dataType)) {
      return upper;
    }
    if (conf.tinyInt1isBit() && startsWithIgnoreCase(t.columnType, "tinyint")) {
      return conf.transformedBitIsBoolean() ? "BOOLEAN" : "BIT";
    }
    // remove the first "(...)" part: "BIGINT(20) UNSIGNED" -> "BIGINT UNSIGNED"
    int open = upper.indexOf('(');
    if (open >= 0 && upper.indexOf(')', open) > 0) {
      int close = upper.indexOf(')');
      return upper.substring(0, open) + upper.substring(close + 1);
    }
    return upper;
  }

  /**
   * Column type attributes derived from SHOW FULL COLUMNS Type and Collation, matching the
   * corresponding INFORMATION_SCHEMA.COLUMNS columns.
   */
  static final class ColumnType {
    /** Full type, as SHOW FULL COLUMNS Type, e.g. "bigint(20) unsigned". */
    final String columnType;

    /** Lower case base type, as INFORMATION_SCHEMA.COLUMNS.DATA_TYPE, e.g. "bigint". */
    final String dataType;

    final String characterSetName;
    final Long characterMaximumLength;
    final Long characterOctetLength;
    final Long numericPrecision;
    final Long numericScale;

    private ColumnType(
        String columnType,
        String dataType,
        String characterSetName,
        Long characterMaximumLength,
        Long characterOctetLength,
        Long numericPrecision,
        Long numericScale) {
      this.columnType = columnType;
      this.dataType = dataType;
      this.characterSetName = characterSetName;
      this.characterMaximumLength = characterMaximumLength;
      this.characterOctetLength = characterOctetLength;
      this.numericPrecision = numericPrecision;
      this.numericScale = numericScale;
    }

    static ColumnType parse(String columnType, String collation) {
      // Find '(' / ')' on the original string: toLowerCase is not length-preserving (e.g. U+0130
      // İ → i + combining dot), so indexes from the lowercased form must not slice the original.
      String trimmed = columnType.trim();
      String lower = trimmed.toLowerCase(Locale.ROOT);
      int end = trimmed.length();
      for (int i = 0; i < trimmed.length(); i++) {
        char c = trimmed.charAt(i);
        if (c == '(' || c == ' ') {
          end = i;
          break;
        }
      }
      String dataType = trimmed.substring(0, end).toLowerCase(Locale.ROOT);
      boolean unsigned = lower.contains(" unsigned");

      // type arguments, e.g. "10,3" for decimal(10,3)
      String args = null;
      int open = trimmed.indexOf('(');
      int close = trimmed.lastIndexOf(')');
      if (open == end && close > open) {
        args = trimmed.substring(open + 1, close);
      }

      String charset = null;
      if (collation != null && !collation.isEmpty()) {
        int idx = collation.indexOf('_');
        charset = idx > 0 ? collation.substring(0, idx) : collation;
      }
      long mbMaxLen = maxBytesPerChar(charset);

      Long charMax = null;
      Long octet = null;
      Long precision = null;
      Long scale = null;
      switch (dataType) {
        case "char":
        case "varchar":
          charMax = firstNumber(args, 1L);
          octet = charMax * mbMaxLen;
          break;
        case "binary":
        case "varbinary":
          charMax = firstNumber(args, 1L);
          octet = charMax;
          break;
        case "tinytext":
          octet = 255L;
          charMax = octet / mbMaxLen;
          break;
        case "text":
          octet = 65535L;
          charMax = octet / mbMaxLen;
          break;
        case "mediumtext":
          octet = 16777215L;
          charMax = octet / mbMaxLen;
          break;
        case "longtext":
          octet = 4294967295L;
          charMax = octet / mbMaxLen;
          break;
        case "tinyblob":
          charMax = octet = 255L;
          break;
        case "blob":
          charMax = octet = 65535L;
          break;
        case "mediumblob":
          charMax = octet = 16777215L;
          break;
        case "longblob":
          charMax = octet = 4294967295L;
          break;
        case "enum":
        case "set":
          {
            List<String> values = enumValues(args);
            long len = 0;
            for (String v : values) {
              long l = v.codePointCount(0, v.length());
              len = "enum".equals(dataType) ? Math.max(len, l) : len + l;
            }
            if ("set".equals(dataType) && values.size() > 1) len += values.size() - 1;
            charMax = len;
            octet = len * mbMaxLen;
            break;
          }
        case "tinyint":
          precision = 3L;
          scale = 0L;
          break;
        case "smallint":
          precision = 5L;
          scale = 0L;
          break;
        case "mediumint":
          // INFORMATION_SCHEMA reports 8 for MEDIUMINT UNSIGNED, unlike other unsigned integers
          precision = unsigned ? 8L : 7L;
          scale = 0L;
          break;
        case "int":
          precision = 10L;
          scale = 0L;
          break;
        case "bigint":
          precision = unsigned ? 20L : 19L;
          scale = 0L;
          break;
        case "float":
        case "double":
          {
            long[] ms = numbers(args);
            if (ms.length >= 2) {
              precision = ms[0];
              scale = ms[1];
            } else {
              precision = "float".equals(dataType) ? 12L : 22L;
            }
            break;
          }
        case "decimal":
          {
            long[] ms = numbers(args);
            precision = ms.length >= 1 ? ms[0] : 10L;
            scale = ms.length >= 2 ? ms[1] : 0L;
            break;
          }
        case "bit":
          precision = firstNumber(args, 1L);
          break;
        case "year":
          // INFORMATION_SCHEMA.COLUMNS: NUMERIC_PRECISION=4, NUMERIC_SCALE=0
          precision = 4L;
          scale = 0L;
          break;
        default:
          break;
      }
      return new ColumnType(trimmed, dataType, charset, charMax, octet, precision, scale);
    }

    private static long maxBytesPerChar(String charset) {
      if (charset == null) return 1;
      switch (charset.toLowerCase(Locale.ROOT)) {
        case "utf8mb4":
        case "utf16":
        case "utf32":
          return 4;
        case "utf8":
        case "utf8mb3":
          return 3;
        case "ucs2":
          return 2;
        default:
          return 1;
      }
    }

    private static long[] numbers(String args) {
      if (args == null || args.trim().isEmpty()) return new long[0];
      String[] parts = args.split(",");
      long[] res = new long[parts.length];
      int n = 0;
      for (String p : parts) {
        try {
          res[n++] = Long.parseLong(p.trim());
        } catch (NumberFormatException e) {
          break;
        }
      }
      long[] out = new long[n];
      System.arraycopy(res, 0, out, 0, n);
      return out;
    }

    private static Long firstNumber(String args, Long defaultValue) {
      long[] ms = numbers(args);
      return ms.length >= 1 ? ms[0] : defaultValue;
    }

    /** Parses enum/set values: "'a','b''c'" gives [a, b'c]. */
    static List<String> enumValues(String args) {
      List<String> values = new ArrayList<>();
      if (args == null) return values;
      StringBuilder current = null;
      for (int i = 0; i < args.length(); i++) {
        char c = args.charAt(i);
        if (current == null) {
          if (c == '\'') current = new StringBuilder();
        } else if (c == '\'') {
          if (i + 1 < args.length() && args.charAt(i + 1) == '\'') {
            current.append('\'');
            i++;
          } else {
            values.add(current.toString());
            current = null;
          }
        } else if (c == '\\' && i + 1 < args.length()) {
          current.append(args.charAt(++i));
        } else {
          current.append(c);
        }
      }
      return values;
    }
  }
}
