import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

// runs a query and returns its rows as maps (column label -> value), ready for gson. the SQL names its columns the
// way the JSON should (resort_id AS "resortID"); timestamps come back as ISO strings
final class Db {
  private Db() {}

  static List<Map<String, Object>> rows(Connection c, String sql, Object... params) throws SQLException {
    try (PreparedStatement ps = c.prepareStatement(sql)) {   // prepared, and postgres caches the plan per connection
      for (int i = 0; i < params.length; i++) {
        ps.setObject(i + 1, params[i]);
      }
      try (ResultSet rs = ps.executeQuery()) {
        ResultSetMetaData meta = rs.getMetaData();
        List<Map<String, Object>> rows = new ArrayList<>();
        while (rs.next()) {
          Map<String, Object> row = new LinkedHashMap<>();
          for (int col = 1; col <= meta.getColumnCount(); col++) {
            Object value = rs.getObject(col);
            row.put(meta.getColumnLabel(col), value instanceof Timestamp ? ((Timestamp) value).toInstant().toString() : value);
          }
          rows.add(row);
        }
        return rows;
      }
    }
  }

  // the first row, or an empty map
  static Map<String, Object> row(Connection c, String sql, Object... params) throws SQLException {
    List<Map<String, Object>> rows = rows(c, sql, params);
    return rows.isEmpty() ? new LinkedHashMap<>() : rows.get(0);
  }
}
