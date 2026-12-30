/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.postgres.operators.PostgresProjectionOperator;
import org.apache.wayang.postgres.operators.PostgresTableSource;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Consumer;

/**
 * PostgreSQL tables and views. Table and column names in SQL come from the catalog, are checked against the real
 * schema at start-up and are quoted. Nothing that the model sends is ever put into SQL.
 */
final class Postgres {

    private static final Set<String> NUMBERS =
            Set.of("smallint", "integer", "bigint", "numeric", "real", "double precision");
    private static final Set<String> OTHERS = Set.of("text", "character varying", "character", "uuid", "boolean",
            "date", "timestamp without time zone", "timestamp with time zone");

    /** A database from the catalog's "connections". The password stays in an environment variable. */
    static final class Database {
        final String url;
        final String user;
        private final String passwordEnv;

        Database(String name, JsonNode node) {
            String address = node.path("url").asText();
            this.user = node.path("user").asText();
            this.passwordEnv = node.path("password_env").asText();
            // These messages leave out the address, in case it holds a password.
            if (!address.startsWith("jdbc:postgresql:") || this.user.isEmpty()) {
                throw new IllegalStateException("Connection '" + name + "' needs a jdbc:postgresql: url and a user");
            }
            if (node.has("password") || address.toLowerCase().contains("password=") || address.contains("@")) {
                throw new IllegalStateException("Connection '" + name + "': put the password in an environment "
                        + "variable and name that variable in 'password_env', not in the catalog");
            }
            // The database refuses every write, even if this program had a mistake.
            this.url = address + (address.contains("?") ? "&" : "?")
                    + "readOnly=true&readOnlyMode=always&ApplicationName=wayang-mcp";
        }

        String password() {
            if (this.passwordEnv.isEmpty()) return "";
            String password = System.getenv(this.passwordEnv);
            if (password == null) throw new IllegalStateException("Set the environment variable " + this.passwordEnv);
            return password;
        }

        java.sql.Connection connect() throws SQLException {
            Properties login = new Properties();
            login.setProperty("user", this.user);
            login.setProperty("password", password());
            return new org.postgresql.Driver().connect(this.url, login);
        }
    }

    private static int queries;

    private Postgres() {
    }

    /** Reads the schema from PostgreSQL's own lists, which needs no permission to read the table's data. */
    static Map<String, Sources.Format> schema(Catalog.Dataset d) throws SQLException {
        String[] parts = d.table.split("\\.", 2); // "customers" or "sales.customers"
        d.table = parts.length == 1 ? quote(parts[0]) : quote(parts[0]) + "." + quote(parts[1]);
        return columns(d);
    }

    /** The columns of d.table, which is already quoted. */
    static Map<String, Sources.Format> columns(Catalog.Dataset d) throws SQLException {
        try (java.sql.Connection db = d.database.connect()) {
            Map<String, Sources.Format> columns = new LinkedHashMap<>();
            try (PreparedStatement query = db.prepareStatement(
                    "SELECT n.nspname, c.relname, a.attname, t.typtype = 'e', a.atttypid::regtype::text"
                            + " FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
                            + " JOIN pg_attribute a ON a.attrelid = c.oid JOIN pg_type t ON t.oid = a.atttypid"
                            + " WHERE c.oid = to_regclass(?) AND c.relkind IN ('r', 'p', 'v', 'm', 'f')"
                            + " AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum")) {
                query.setString(1, d.table);
                ResultSet r = query.executeQuery();
                while (r.next()) {
                    d.table = quote(r.getString(1)) + "." + quote(r.getString(2)); // the exact table, from now on
                    Sources.Format f = new Sources.Format();
                    String type = r.getString(5);
                    f.number = NUMBERS.contains(type);
                    f.supported = f.number || OTHERS.contains(type) || r.getBoolean(4); // the last one: an enum
                    f.utc = type.equals("timestamp with time zone");
                    columns.put(r.getString(3), f);
                }
            }
            if (columns.isEmpty()) throw new IllegalStateException(d.name + ": this table is not in the database");
            return columns;
        }
    }

    static void forEach(Catalog.Dataset d, Catalog.Column c, Consumer<Object> use) throws SQLException {
        try (java.sql.Connection db = d.database.connect(); Statement query = db.createStatement()) {
            db.setAutoCommit(false); // with a fetch size, this reads in pieces instead of all rows at once
            query.setFetchSize(10_000);
            ResultSet r = query.executeQuery("SELECT " + quote(c.name) + " FROM " + d.table);
            while (r.next()) use.accept(r.getObject(1));
        }
    }

    /**
     * SELECT only the needed columns. The projection is PostgreSQL's own operator and not a general one, because
     * then Wayang cannot choose to read whole rows, with hidden columns, and drop columns later.
     */
    static Operator read(Catalog.Dataset d, String[] names) {
        String[] columns = new String[Math.max(1, names.length)];
        columns[0] = "1"; // a plain row count needs no column
        for (int i = 0; i < names.length; i++) columns[i] = quote(names[i]);
        PostgresTableSource source = new PostgresTableSource(d.table);
        PostgresProjectionOperator projection = new PostgresProjectionOperator(columns);
        source.connectTo(0, projection, 0);
        return projection;
    }

    /** Wayang knows one PostgreSQL address at a time, so set it before each query. */
    static void configure(Configuration conf, Query q) {
        Database database = null;
        for (int i = 0; i <= q.joins.size(); i++) {
            Database next = q.source(i).database;
            if (next == null) continue;
            if (database != null && next != database) {
                throw new UserError("These datasets are in two different databases and cannot be joined with each other.");
            }
            database = next;
        }
        if (database == null) return;
        // Wayang 1.2.0 never closes the connection it reads from. The driver closes it once Java's garbage collector
        // finds it, so run that now and then; otherwise a quiet server could use up the database's connections.
        if (++queries % 10 == 0) System.gc();
        conf.setProperty("wayang.postgres.jdbc.url", database.url);
        conf.setProperty("wayang.postgres.jdbc.user", database.user);
        conf.setProperty("wayang.postgres.jdbc.password", database.password());
    }

    private static String quote(String name) {
        return '"' + name.replace("\"", "\"\"") + '"';
    }
}
