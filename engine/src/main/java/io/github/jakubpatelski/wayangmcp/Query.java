/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.jakubpatelski.wayangmcp.Catalog.Access;
import io.github.jakubpatelski.wayangmcp.Catalog.Column;
import io.github.jakubpatelski.wayangmcp.Catalog.Dataset;
import io.github.jakubpatelski.wayangmcp.Catalog.Type;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A validated aggregate query. The model sends data (names, operators, values), never code, and every name is
 * checked against the {@link Catalog} here, before a Wayang plan exists.
 */
public class Query {

    /** Where a needed value sits: in the main dataset or in the joined one. */
    static class Ref implements Serializable {
        final String label;
        final boolean joined;
        final int index;
        final boolean number;
        /** The administrator's bounds, or null. */
        final Double lower;
        final Double upper;

        Ref(String label, boolean joined, Column column) {
            this.label = label;
            this.joined = joined;
            this.index = column.index;
            this.number = column.type == Type.NUMBER;
            this.lower = column.lower;
            this.upper = column.upper;
        }
    }

    static class Filter implements Serializable {
        Ref ref;
        String op;
        final ArrayList<Object> values = new ArrayList<>();

        boolean test(Object actual) {
            if (actual == null) return false;
            switch (op) {
                case "in": return values.contains(actual);
                case "eq": return actual.equals(values.get(0));
                case "ne": return !actual.equals(values.get(0));
                case "contains":
                    return actual.toString().toLowerCase().contains(values.get(0).toString().toLowerCase());
                default:
            }
            @SuppressWarnings("unchecked")
            int c = ((Comparable<Object>) actual).compareTo(values.get(0));
            switch (op) {
                case "lt": return c < 0;
                case "le": return c <= 0;
                case "gt": return c > 0;
                default: return c >= 0;
            }
        }
    }

    static class Aggregate implements Serializable {
        String fn;
        /** Null for count(*). */
        Ref ref;
        String label;
    }

    private static final Set<String> OPS = Set.of("eq", "ne", "lt", "le", "gt", "ge", "in", "contains");
    private static final Set<String> FNS = Set.of("count", "sum", "avg", "min", "max");

    final Dataset main;
    Dataset joined;
    int leftKey = -1;
    int rightKey = -1;
    final ArrayList<Filter> filters = new ArrayList<>();
    final ArrayList<Ref> groupBy = new ArrayList<>();
    final ArrayList<Aggregate> aggregates = new ArrayList<>();
    String orderBy;
    boolean descending;
    int limit;

    Query(Catalog catalog, JsonNode json) {
        this.main = dataset(catalog, json.path("dataset").asText());

        JsonNode join = json.path("join");
        if (join.isObject()) {
            this.joined = dataset(catalog, join.path("dataset").asText());
            Column left = visible(this.main, join.path("left_column").asText());
            Column right = visible(this.joined, join.path("right_column").asText());
            for (Column c : new Column[]{left, right}) {
                if (c.access == Access.AGGREGATE) throw new UserError("Column '" + c.name + "' cannot be a join key.");
            }
            if (!right.unique) {
                throw new UserError("Join onto a lookup dataset: '" + joined.name + "." + right.name + "' is not unique.");
            }
            this.leftKey = left.index;
            this.rightKey = right.index;
        }

        for (JsonNode f : json.path("filters")) {
            Filter filter = new Filter();
            filter.ref = publicRef(f.path("column").asText(), "filter on");
            filter.op = f.path("op").asText();
            if (!OPS.contains(filter.op)) throw new UserError("Unknown filter op. Use one of " + sorted(OPS) + ".");
            JsonNode value = f.path("value");
            if (value.isArray() != filter.op.equals("in")) throw new UserError("Only 'in' takes a list, and it needs one.");
            if (value.isArray()) value.forEach(v -> filter.values.add(literal(filter.ref, v)));
            else filter.values.add(literal(filter.ref, value));
            this.filters.add(filter);
        }

        for (JsonNode g : json.path("group_by")) this.groupBy.add(publicRef(g.asText(), "group by"));

        for (JsonNode a : json.path("aggregates")) {
            Aggregate agg = new Aggregate();
            agg.fn = a.path("fn").asText();
            if (!FNS.contains(agg.fn)) throw new UserError("Unknown aggregate. Use one of " + sorted(FNS) + ".");
            if (a.hasNonNull("column")) {
                agg.ref = aggregateRef(a.get("column").asText(), agg.fn);
                if (!agg.fn.equals("count") && !agg.ref.number) {
                    throw new UserError("'" + agg.fn + "' needs a number column.");
                }
            } else if (!agg.fn.equals("count")) {
                throw new UserError("'" + agg.fn + "' needs a column.");
            }
            agg.label = agg.ref == null ? "count" : agg.fn + "_" + agg.ref.label;
            this.aggregates.add(agg);
        }
        if (this.aggregates.isEmpty()) throw new UserError("Ask for at least one aggregate; raw rows are not available.");

        List<String> labels = labels();
        if (new HashSet<>(labels).size() != labels.size()) throw new UserError("The same output column appears twice.");
        if (json.hasNonNull("order_by")) {
            this.orderBy = json.get("order_by").asText();
            if (!labels.contains(this.orderBy)) throw new UserError("order_by must be one of " + labels + ".");
        }
        this.descending = json.path("descending").asBoolean(true);
        int asked = json.path("limit").asInt(catalog.maxRows);
        if (asked < 1) throw new UserError("limit must be at least 1.");
        this.limit = Math.min(asked, catalog.maxRows);
    }

    List<String> labels() {
        List<String> labels = new ArrayList<>();
        this.groupBy.forEach(r -> labels.add(r.label));
        this.aggregates.forEach(a -> labels.add(a.label));
        return labels;
    }

    private static List<String> sorted(Set<String> s) {
        List<String> l = new ArrayList<>(s);
        l.sort(null);
        return l;
    }

    static Dataset dataset(Catalog catalog, String name) {
        Dataset d = catalog.datasets.get(name);
        if (d == null) throw new UserError("Unknown dataset. Available: " + catalog.datasets.keySet() + ".");
        return d;
    }

    /** Hidden columns get the same answer as columns that do not exist. */
    private static Column visible(Dataset d, String name) {
        Column c = d.columns.get(name);
        if (c == null || c.access == Access.HIDDEN) throw new UserError("No column '" + name + "' in '" + d.name + "'.");
        return c;
    }

    private boolean isJoined(String name) {
        return this.joined != null && name.startsWith(this.joined.name + ".");
    }

    private Column resolve(String name) {
        return isJoined(name)
                ? visible(this.joined, name.substring(this.joined.name.length() + 1))
                : visible(this.main, name);
    }

    private Ref publicRef(String name, String use) {
        Column c = resolve(name);
        if (c.access != Access.PUBLIC) {
            throw new UserError("Policy: cannot " + use + " '" + name + "' (" + c.access.name().toLowerCase() + " only).");
        }
        return new Ref(name, isJoined(name), c);
    }

    private Ref aggregateRef(String name, String fn) {
        Column c = resolve(name);
        if (c.access == Access.KEY) throw new UserError("Policy: '" + name + "' can only be used to join.");
        if (c.access == Access.AGGREGATE) {
            // min and max return one subject's exact value.
            if (fn.equals("min") || fn.equals("max")) {
                throw new UserError("Policy: '" + fn + "' would reveal a single value of '" + name + "'. Use avg, sum or count.");
            }
            // One lookup row repeats for every match, so a large group could still expose a single value.
            if (isJoined(name)) throw new UserError("Policy: '" + name + "' cannot be aggregated through a join.");
        }
        return new Ref(name, isJoined(name), c);
    }

    private static Object literal(Ref ref, JsonNode v) {
        if (!ref.number) {
            if (!v.isValueNode() || v.isNull()) throw new UserError("Filter value for '" + ref.label + "' must be text.");
            return v.asText();
        }
        if (!v.isNumber()) throw new UserError("Filter value for '" + ref.label + "' must be a number.");
        return v.asDouble();
    }
}
