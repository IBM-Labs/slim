import java.nio.file.*;
import java.sql.*;
import java.util.*;

public class PgLoad {
  public static void main(String[] a) throws Exception {
    String port = a[0], db = a[1], role = a[2], pw = a[3];
    List<String[]> rows = new ArrayList<>();
    for (String l : Files.readAllLines(Path.of(a[4])).subList(1, Files.readAllLines(Path.of(a[4])).size())) rows.add(l.split(","));
    try (Connection c = DriverManager.getConnection("jdbc:postgresql://localhost:" + port + "/postgres", "ysb", "ysb");
         Statement s = c.createStatement()) {
      ResultSet r = s.executeQuery("SELECT 1 FROM pg_roles WHERE rolname = '" + role + "'");
      if (!r.next()) s.execute("CREATE ROLE " + role + " LOGIN PASSWORD '" + pw + "'");
      r = s.executeQuery("SELECT 1 FROM pg_database WHERE datname = '" + db + "'");
      if (!r.next()) s.execute("CREATE DATABASE " + db + " OWNER " + role);
    }
    try (Connection c = DriverManager.getConnection("jdbc:postgresql://localhost:" + port + "/" + db, role, pw)) {
      try (Statement s = c.createStatement()) {
        s.execute("DROP TABLE IF EXISTS campaigns");
        s.execute("CREATE TABLE campaigns (ad_id VARCHAR(36) PRIMARY KEY, campaign_id VARCHAR(36) NOT NULL)");
      }
      try (PreparedStatement p = c.prepareStatement("INSERT INTO campaigns (ad_id, campaign_id) VALUES (?, ?)")) {
        for (String[] r : rows) { p.setString(1, r[0]); p.setString(2, r[1]); p.addBatch(); }
        p.executeBatch();
      }
      Map<String, String> back = new HashMap<>();
      try (Statement s = c.createStatement(); ResultSet r = s.executeQuery("SELECT ad_id, campaign_id FROM campaigns")) {
        while (r.next()) back.put(r.getString(1), r.getString(2));
      }
      int bad = 0;
      for (String[] r : rows) if (!r[1].equals(back.get(r[0]))) bad++;
      System.out.println(db + ".campaigns: " + back.size() + " rows, " + bad + " differ from the CSV" + (bad == 0 && back.size() == rows.size() ? " OK" : " FAIL"));
    }
  }
}
