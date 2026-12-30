/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.operators.FilterOperator;
import org.apache.wayang.basic.operators.FlatMapOperator;
import org.apache.wayang.basic.operators.MapOperator;
import org.apache.wayang.basic.operators.TextFileSource;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.core.plan.wayangplan.UnaryToUnaryOperator;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.function.Consumer;

/**
 * Reads a dataset, wherever it is stored. Every source is turned into the same rows: one text per column, or null if
 * the value is missing or the query does not need it. So the privacy rules, filters and joins work the same for all,
 * and a key such as 5 matches in a CSV file, a Parquet file and a database.
 */
final class Sources {

    enum Kind { CSV, PARQUET, POSTGRES }

    /** What the real schema says about a column's type, as far as it is needed to turn values into text. */
    static final class Format implements Serializable {
        /** False for types such as lists or images, which can only be hidden. */
        boolean supported = true;
        boolean number;
        /** Digits after the decimal point, for sources that store a decimal as a whole number. */
        int scale;
        /** For sources that store a date or time as a count since 1970: DAYS, MILLIS or MICROS. */
        ChronoUnit since1970;
        /** A moment in time (shown in UTC) instead of a local date and time. */
        boolean utc;

        @Override
        public String toString() {
            return this.supported + "/" + this.number + "/" + this.scale + "/" + this.since1970 + "/" + this.utc;
        }
    }

    private Sources() {
    }

    /** The columns that really exist, in order. The catalog is checked against them. */
    static Map<String, Format> schema(Catalog.Dataset d) throws Exception {
        return d.kind == Kind.PARQUET ? ParquetFiles.schema(d) : Postgres.schema(d);
    }

    /**
     * What must stay the same while the server runs. The catalog was checked against the columns at start-up. If the
     * data is replaced, another column can sit where the person or a public column was.
     */
    static String shape(Catalog.Dataset d, Map<String, Format> schema) {
        switch (d.kind) {
            case CSV: return d.headerLine; // columns are found by position
            // By position too: on Java Streams, Wayang returns the columns in the order of the file.
            case PARQUET: return schema.toString();
            default: // PostgreSQL finds columns by name, so other columns and the order do not matter
                StringBuilder used = new StringBuilder();
                for (String name : d.columns.keySet()) used.append(name).append('=').append(schema.get(name)).append('\n');
                return used.toString();
        }
    }

    /** Call this before reading the data, and again after it, before anything is released. */
    static void requireSameColumns(Catalog.Dataset d) {
        String now;
        try {
            if (d.kind == Kind.CSV) now = Csv.header(d.file);
            else now = shape(d, d.kind == Kind.PARQUET ? ParquetFiles.schema(d) : Postgres.columns(d));
        } catch (Exception e) {
            e.printStackTrace();
            throw new UserError("The data of '" + d.name + "' cannot be read. Its owner can find details in the server log.");
        }
        if (!d.shape.equals(now)) {
            throw new UserError("The columns of '" + d.name + "' have changed, so it cannot be used. Its owner should check "
                    + "the data settings and then restart the server.");
        }
    }

    /** A join on a repeated key would multiply rows and make small groups look large, so verify the claim. */
    static void checkUnique(Catalog.Dataset d, Catalog.Column c) throws Exception {
        Set<String> seen = new HashSet<>();
        // Compare the texts that a join would compare: 'A' and 'A ' are different in a database, but not in a join.
        Consumer<Object> check = v -> {
            if (!seen.add(text(v, c.format))) {
                throw new IllegalStateException(d.name + ": a column marked unique has repeated values");
            }
        };
        if (d.kind == Kind.PARQUET) ParquetFiles.forEach(d, c, check);
        else Postgres.forEach(d, c, check);
    }

    /** The operators that read a dataset. Only the needed columns leave a database or a Parquet file. */
    static UnaryToUnaryOperator<?, Record> read(Catalog.Dataset d, SortedSet<Integer> needed) {
        if (d.kind == Kind.CSV) return readCsv(d);

        int width = d.fields.size();
        int[] positions = needed.stream().mapToInt(i -> i).toArray();
        Format[] formats = new Format[positions.length];
        String[] names = new String[positions.length];
        for (int i = 0; i < positions.length; i++) {
            names[i] = d.fields.get(positions[i]);
            formats[i] = d.columns.get(names[i]).format;
        }
        Operator source = d.kind == Kind.PARQUET ? ParquetFiles.read(d, names) : Postgres.read(d, names);
        MapOperator<Record, Record> toText = new MapOperator<>(r -> {
            Object[] cells = new Object[width];
            for (int i = 0; i < positions.length; i++) cells[positions[i]] = text(r.getField(i), formats[i]);
            return new Record(cells);
        }, Record.class, Record.class);
        source.connectTo(0, toText, 0);
        return toText;
    }

    private static FlatMapOperator<String, Record> readCsv(Catalog.Dataset d) {
        String header = d.headerLine;
        TextFileSource source = new TextFileSource(d.url);
        FilterOperator<String> dataLines = new FilterOperator<>(
                line -> !line.isEmpty() && !Csv.stripBom(line).equals(header), String.class);
        int width = d.fields.size();
        FlatMapOperator<String, Record> split = new FlatMapOperator<>(line -> {
            List<String> row = Csv.row(line, width);
            if (row == null) return List.of();
            Object[] cells = row.toArray();
            for (int i = 0; i < cells.length; i++) cells[i] = clean((String) cells[i]);
            return List.of(new Record(cells));
        }, String.class, Record.class);
        source.connectTo(0, dataLines, 0);
        dataLines.connectTo(0, split, 0);
        return split;
    }

    private static String clean(String s) {
        s = s.trim();
        return s.isEmpty() ? null : s;
    }

    /** Java Streams, Spark and JDBC return different Java classes for the same value; make one text of them. */
    static String text(Object v, Format f) {
        if (v == null) return null;
        if (v instanceof Double || v instanceof Float) {
            return Double.isFinite(((Number) v).doubleValue()) ? plain(new BigDecimal(v.toString())) : null;
        }
        if (v instanceof BigDecimal) return plain((BigDecimal) v);
        if (v instanceof Number) {
            long n = ((Number) v).longValue();
            if (f.since1970 == null) return plain(BigDecimal.valueOf(n, f.scale));
            switch (f.since1970) {
                case DAYS: return LocalDate.ofEpochDay(n).toString();
                case MILLIS: return time(Instant.ofEpochMilli(n), f);
                default: return time(Instant.EPOCH.plus(n, f.since1970), f);
            }
        }
        if (v instanceof java.sql.Timestamp) return time(((java.sql.Timestamp) v).toInstant(), f); // Engine sets UTC
        if (v instanceof Instant) return time((Instant) v, f);
        if (v instanceof LocalDateTime) return time(((LocalDateTime) v).toInstant(ZoneOffset.UTC), f);
        return clean(v.toString()); // also java.sql.Date and LocalDate, which print as 2024-01-31
    }

    /** 5, 5.0 and 5.00 are the same number, so they must be the same group and the same key. */
    private static String plain(BigDecimal n) {
        return n.stripTrailingZeros().toPlainString();
    }

    private static String time(Instant t, Format f) {
        return DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(t.atOffset(ZoneOffset.UTC)) + (f.utc ? "+00:00" : "");
    }
}
