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
        public String headerLine;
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

    public static Catalog load(Path file) throws IOException {
        JsonNode root = new ObjectMapper().readTree(file.toFile());
        Catalog catalog = new Catalog();
        catalog.minGroupSize = root.path("policy").path("min_group_size").asInt(5);
        catalog.maxRows = root.path("policy").path("max_rows").asInt(100);
        root.path("features").forEach(f -> catalog.features.add(f.asText()));
        root.path("platforms").forEach(p -> catalog.platforms.add(p.asText()));
        if (catalog.platforms.isEmpty()) catalog.platforms.add("java");
        for (JsonNode node : root.path("datasets")) {
            Dataset d = loadDataset(node, file.toAbsolutePath().getParent());
            catalog.datasets.put(d.name, d);
        }
        catalog.privacy = Privacy.load(root, file, catalog);
        return catalog;
    }

    private static Dataset loadDataset(JsonNode node, Path baseDir) throws IOException {
        Dataset d = new Dataset();
        d.name = node.path("name").asText();
        d.description = node.path("description").asText("");
        Path csv = baseDir.resolve(node.path("path").asText()).normalize();
        d.url = csv.toUri().toString();
        try (BufferedReader reader = Files.newBufferedReader(csv, StandardCharsets.UTF_8)) {
            d.headerLine = reader.readLine();
        }
        if (d.headerLine == null) throw new IllegalStateException(d.name + ": file is empty");
        d.headerLine = Csv.stripBom(d.headerLine);
        List<String> header = Csv.split(d.headerLine);

        for (JsonNode c : node.path("columns")) {
            String name = c.path("name").asText();
            int index = header.indexOf(name);
            if (index < 0) throw new IllegalStateException(d.name + ": no column '" + name + "' in the file");
            // Anything not marked is hidden, so a forgotten setting never exposes data.
            Column column = new Column(name,
                    Type.valueOf(c.path("type").asText("string").toUpperCase()),
                    Access.valueOf(c.path("access").asText("hidden").toUpperCase()),
                    c.path("description").asText(""), c.path("unique").asBoolean(false), index);
            if (c.path("lower").isNumber()) column.lower = c.get("lower").asDouble();
            if (c.path("upper").isNumber()) column.upper = c.get("upper").asDouble();
            d.columns.put(name, column);
            if (column.unique) checkUnique(d, csv, index);
        }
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
                List<String> cells = Csv.split(line);
                // Trimmed, because the join compares trimmed keys.
                if (index < cells.size() && !seen.add(cells.get(index).trim())) {
                    throw new IllegalStateException(d.name + ": a column marked unique has repeated values");
                }
            }
        }
    }
}
