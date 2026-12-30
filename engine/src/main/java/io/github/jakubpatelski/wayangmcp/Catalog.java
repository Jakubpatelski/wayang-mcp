/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** The datasets an administrator chose to expose, and what the model may do with each column. */
public class Catalog {

    /**
     * PUBLIC: filter, group and aggregate freely.
     * AGGREGATE: only inside count/sum/avg.
     * KEY: only to join on.
     * HIDDEN: never usable, never mentioned.
     */
    public enum Access { PUBLIC, AGGREGATE, KEY, HIDDEN }

    public enum Type { STRING, NUMBER }

    public static class Column {
        public final String name;
        public final Type type;
        public final Access access;
        public final String description;
        public final boolean unique;
        /** Position in the file. */
        public final int index;
        /** The real type; null for CSV, where everything is text. */
        Sources.Format format;
        /** Lowest and highest plausible value, set by the administrator; needed for noise. Null if not set. */
        public Double lower;
        public Double upper;

        Column(String name, Type type, Access access, String description, boolean unique, int index) {
            this.name = name;
            this.type = type;
            this.access = access;
            this.description = description;
            this.unique = unique;
            this.index = index;
        }
    }

    public static class Dataset {
        public String name;
        public String description;
        public String url;
        /** The data file; null for a database. */
        Path file;
        public String headerLine;
        /** The columns as they were at start-up; see {@link Sources#requireSameColumns}. */
        String shape;
        Sources.Kind kind = Sources.Kind.CSV;
        /** For PostgreSQL only: where the table is, and its full, quoted name. */
        Postgres.Database database;
        String table;
        /** Names of all columns that really exist, in order. */
        List<String> fields;
        /** Column identifying the person (or other subject) a row is about; null means one row is one subject. */
        public Column subject;
        /** Set in noise mode if the data is about people: exact answers are then forbidden. */
        Privacy.Protection protection;
        public final Map<String, Column> columns = new LinkedHashMap<>();
    }

    public final Map<String, Dataset> datasets = new LinkedHashMap<>();
    public final List<String> platforms = new ArrayList<>();
    /** Optional tools the administrator switched on, such as "clustering". */
    public final Set<String> features = new HashSet<>();
    public int minGroupSize;
    public int maxRows;
    Privacy privacy;

    public static Catalog load(Path file) throws Exception {
        JsonNode root = new ObjectMapper().readTree(file.toFile());
        Catalog catalog = new Catalog();
        catalog.minGroupSize = root.path("policy").path("min_group_size").asInt(5);
        catalog.maxRows = root.path("policy").path("max_rows").asInt(100);
        root.path("features").forEach(f -> catalog.features.add(f.asText()));
        root.path("platforms").forEach(p -> catalog.platforms.add(p.asText()));
        if (catalog.platforms.isEmpty()) catalog.platforms.add("java");
        Map<String, Postgres.Database> databases = new HashMap<>();
        root.path("connections").fields().forEachRemaining(
                c -> databases.put(c.getKey(), new Postgres.Database(c.getKey(), c.getValue())));
        for (JsonNode node : root.path("datasets")) {
            try {
                Dataset d = loadDataset(node, file.toAbsolutePath().getParent(), databases);
                catalog.datasets.put(d.name, d);
            } catch (NoClassDefFoundError e) { // the desktop extension leaves these libraries out to stay small
                System.err.println("No " + node.path("type").asText() + " support installed; leaving out dataset '"
                        + node.path("name").asText() + "'.");
            }
        }
        catalog.privacy = Privacy.load(root, file, catalog);
        return catalog;
    }

    private static Dataset loadDataset(JsonNode node, Path baseDir, Map<String, Postgres.Database> databases)
            throws Exception {
        Dataset d = new Dataset();
        d.name = node.path("name").asText();
        d.description = node.path("description").asText("");
        d.kind = Sources.Kind.valueOf(node.path("type").asText("csv").toUpperCase());
        Path file = baseDir.resolve(node.path("path").asText()).normalize();
        Map<String, Sources.Format> schema = Map.of();
        if (d.kind != Sources.Kind.POSTGRES) d.file = file;
        if (d.kind == Sources.Kind.CSV) {
            d.url = file.toUri().toString();
            d.headerLine = Csv.header(file);
            if (d.headerLine == null) throw new IllegalStateException(d.name + ": file is empty");
            d.fields = Csv.split(d.headerLine);
        } else {
            if (d.kind == Sources.Kind.PARQUET) {
                d.url = "file://" + file.toUri().getPath(); // the Parquet library wants spaces as they are, not as %20
            } else {
                d.database = databases.get(node.path("connection").asText());
                d.table = node.path("table").asText();
                if (d.database == null) throw new IllegalStateException(d.name + ": unknown 'connection'");
            }
            schema = Sources.schema(d);
            d.fields = new ArrayList<>(schema.keySet());
        }

        for (JsonNode c : node.path("columns")) {
            String name = c.path("name").asText();
            int index = d.fields.indexOf(name);
            if (index < 0) throw new IllegalStateException(d.name + ": no column '" + name + "' in the data");
            // Anything not marked is hidden, so a forgotten setting never exposes data.
            Column column = new Column(name,
                    Type.valueOf(c.path("type").asText("string").toUpperCase()),
                    Access.valueOf(c.path("access").asText("hidden").toUpperCase()),
                    c.path("description").asText(""), c.path("unique").asBoolean(false), index);
            if (c.path("lower").isNumber()) column.lower = c.get("lower").asDouble();
            if (c.path("upper").isNumber()) column.upper = c.get("upper").asDouble();
            d.columns.put(name, column);
            if (d.kind == Sources.Kind.CSV) {
                if (column.unique) checkUnique(d, file, index);
                continue;
            }
            column.format = schema.get(name);
            boolean used = column.access != Access.HIDDEN || column.unique || name.equals(node.path("subject").asText());
            if (used && !column.format.supported) {
                throw new IllegalStateException(d.name + ": column '" + name + "' has a type that can only be hidden");
            }
            if (used && column.type == Type.NUMBER && !column.format.number) {
                throw new IllegalStateException(d.name + ": column '" + name + "' does not contain numbers");
            }
            if (column.unique) Sources.checkUnique(d, column);
        }
        d.shape = Sources.shape(d, schema);
        if (node.hasNonNull("subject")) {
            d.subject = d.columns.get(node.get("subject").asText());
            if (d.subject == null) throw new IllegalStateException(d.name + ": 'subject' is not a listed column");
        }
        return d;
    }

    /** A join on a repeated key would multiply rows and make small groups look large, so verify the claim. */
    private static void checkUnique(Dataset d, Path csv, int index) throws IOException {
        Set<String> seen = new HashSet<>();
        try (BufferedReader reader = Files.newBufferedReader(csv, StandardCharsets.UTF_8)) {
            reader.readLine();
            for (String line; (line = reader.readLine()) != null; ) {
                List<String> cells = line.isEmpty() ? null : Csv.row(line, d.fields.size());
                // Trimmed, because the join compares trimmed keys.
                if (cells != null && !seen.add(cells.get(index).trim())) {
                    throw new IllegalStateException(d.name + ": a column marked unique has repeated values");
                }
            }
        }
    }
}
