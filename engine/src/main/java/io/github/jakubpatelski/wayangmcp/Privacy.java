/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * The settings of noise mode, and the gate that every request passes in that mode.
 *
 * <p>In threshold mode ("privacy" missing in the catalog) nothing here has any effect. In noise mode each dataset is
 * either about people, and then answered only by {@link NoisyQuery}, or explicitly not about people, and then exact.
 *
 * <p>RULE FOR NEW KINDS OF ANALYSIS: {@link #checkRequest} refuses every field, function and action that is not listed
 * here. Add something only after working out how much ONE PERSON can change its result, and after giving it a share of
 * the epsilon of the question in {@link NoisyQuery}.
 */
final class Privacy {

    /** What a dataset about people needs. A dataset without a Protection is answered exactly. */
    static final class Protection {
        /** One person counts for at most this many rows in one group, and in at most this many groups. */
        int maxRows = 1;
        int maxGroups = 1;
        /** Identifies the data in the budget file. It is the file and not the name, so renaming does not reset it. */
        String budgetKey;
    }

    private static final Set<String> ACTIONS = Set.of("list", "describe", "query", "explain");
    private static final Set<String> QUERY_FIELDS = Set.of(
            "dataset", "aggregates", "group_by", "filters", "join", "order_by", "descending", "limit");
    private static final Set<String> AGGREGATE_FIELDS = Set.of("fn", "column");
    /** Every filter must look at one row at a time. A filter such as "above average" would need its own analysis. */
    private static final Set<String> FILTER_FIELDS = Set.of("column", "op", "value");
    private static final Set<String> FILTER_OPS = Set.of("eq", "ne", "lt", "le", "gt", "ge", "in", "contains");
    private static final Set<String> JOIN_FIELDS = Set.of("dataset", "left_column", "right_column");

    /** False means threshold mode. */
    boolean noise;
    BigDecimal epsilonPerQuery;
    BigDecimal epsilonBudget;
    Budget budget;

    // Start-up: read the settings, and refuse to start when something needed for the guarantee is missing.

    static Privacy load(JsonNode root, Path catalogFile, Catalog catalog) throws IOException {
        Privacy p = new Privacy();
        JsonNode policy = root.path("policy");
        String mode = policy.path("privacy").asText("threshold");
        if (mode.equals("threshold")) return p;
        if (!mode.equals("noise")) throw new IllegalStateException("policy.privacy must be \"threshold\" or \"noise\"");
        p.noise = true;
        p.epsilonPerQuery = epsilon(policy, "epsilon_per_query", "0.5");
        p.epsilonBudget = epsilon(policy, "epsilon_budget", "10");
        if (p.epsilonBudget.compareTo(p.epsilonPerQuery) < 0) {
            throw new IllegalStateException("policy.epsilon_budget must be at least epsilon_per_query");
        }
        if (p.epsilonBudget.divideToIntegralValue(p.epsilonPerQuery).intValue() > Budget.MAX_QUESTIONS) {
            throw new IllegalStateException("policy: epsilon_budget / epsilon_per_query allows more than " + Budget.MAX_QUESTIONS
                    + " questions; raise epsilon_per_query or lower epsilon_budget");
        }
        Path folder = catalogFile.toRealPath().getParent();
        Map<String, String> aboutWhom = new HashMap<>();
        p.budget = new Budget(folder, p.epsilonBudget);
        for (JsonNode node : root.path("datasets")) {
            Catalog.Dataset d = catalog.datasets.get(node.path("name").asText());
            if (d == null) continue; // left out, because support for this kind of source is not installed
            d.protection = protection(node, d, folder);
            // The same data under a second name must not give exact answers, or protect rows where the first protects people.
            String data = d.file == null ? d.database.url + " " + d.table : d.file.toRealPath().toString();
            String who = d.protection == null ? "nobody" : d.subject == null ? "every row" : "column " + d.subject.name;
            String before = aboutWhom.putIfAbsent(data, who);
            if (before != null && !before.equals(who)) {
                throw new IllegalStateException(d.name + ": its data is listed twice, and the settings disagree about who the "
                        + "rows are about");
            }
        }
        return p;
    }

    private static BigDecimal epsilon(JsonNode policy, String name, String standard) {
        JsonNode value = policy.path(name);
        if (!value.isMissingNode() && !value.isNumber()) throw new IllegalStateException("policy." + name + " must be a number");
        BigDecimal e = new BigDecimal(value.isNumber() ? value.asText() : standard);
        if (e.compareTo(new BigDecimal("0.001")) < 0 || e.compareTo(new BigDecimal("1000000")) > 0) {
            throw new IllegalStateException("policy." + name + " must be from 0.001 to 1000000");
        }
        return e;
    }

    private static Protection protection(JsonNode node, Catalog.Dataset d, Path folder) throws IOException {
        boolean aboutPeople = node.path("about_people").asBoolean(true);
        if (!aboutPeople) {
            if (d.subject != null) throw new IllegalStateException(d.name + ": has a 'subject', so it is about people");
            for (Catalog.Column c : d.columns.values()) checkBounds(d, c, false);
            return null;
        }
        boolean oneRow = node.path("one_row_per_person").asBoolean(false);
        if (d.subject == null && !oneRow) {
            throw new IllegalStateException(d.name + ": noise needs to know who the rows are about. Set \"subject\" to the "
                    + "column that identifies a person, or \"one_row_per_person\": true if nobody has two rows, or "
                    + "\"about_people\": false if the data is not about people (answers are then exact)");
        }
        Protection p = new Protection();
        if (d.subject != null) {
            p.maxRows = limit(node, d, "max_rows_per_person");
            p.maxGroups = limit(node, d, "max_groups_per_person");
        }
        for (Catalog.Column c : d.columns.values()) checkBounds(d, c, true);
        if (d.file == null) {
            // The budget needs a name that stays the same for the same data. A database has none that is clearly safe:
            // a view, a new copy of the table or another address of the server would start with an unused budget.
            throw new IllegalStateException(d.name + ": noise is not supported for PostgreSQL data about people. Use a "
                    + "file, or set \"about_people\": false if this data is not about people");
        }
        Path data = d.file.toRealPath();
        p.budgetKey = (data.startsWith(folder) ? folder.relativize(data) : data).toString().replace('\\', '/');
        return p;
    }

    private static int limit(JsonNode node, Catalog.Dataset d, String name) {
        JsonNode value = node.path(name);
        if (value.isMissingNode()) return 1;
        if (!value.isInt() || value.asInt() < 1 || value.asInt() > 1000) {
            throw new IllegalStateException(d.name + ": " + name + " must be a whole number from 1 to 1000");
        }
        return value.asInt();
    }

    private static void checkBounds(Catalog.Dataset d, Catalog.Column c, boolean aboutPeople) {
        String name = d.name + "." + c.name;
        if (c.lower == null && c.upper == null) {
            if (!aboutPeople || c.type != Catalog.Type.NUMBER || c.access != Catalog.Access.AGGREGATE) return;
            throw new IllegalStateException(name + ": noise needs \"lower\" and \"upper\", the lowest and highest value that "
                    + "is plausible. Choose them from general knowledge; do not look them up in the data, because that leaks it");
        }
        if (c.lower == null || c.upper == null || !(c.lower < c.upper) || Math.max(-c.lower, c.upper) > 1e15) {
            throw new IllegalStateException(name + ": needs both \"lower\" and \"upper\", with lower below upper");
        }
    }

    // Every request: the gate.

    /** Refuse whatever this mode does not know. Looks only at the request, never at data, so a refusal costs nothing. */
    void checkRequest(JsonNode request) {
        if (!this.noise) return;
        if (!ACTIONS.contains(request.path("action").asText())) throw unsupported("this kind of analysis");
        JsonNode query = request.path("query");
        checkFields(query, QUERY_FIELDS);
        checkFields(query.path("join"), JOIN_FIELDS);
        for (JsonNode a : query.path("aggregates")) checkFields(a, AGGREGATE_FIELDS);
        for (JsonNode f : query.path("filters")) {
            checkFields(f, FILTER_FIELDS);
            if (!FILTER_OPS.contains(f.path("op").asText())) throw unsupported("this filter");
        }
    }

    private static void checkFields(JsonNode node, Set<String> known) {
        for (Iterator<Map.Entry<String, JsonNode>> i = node.fields(); i.hasNext(); ) {
            Map.Entry<String, JsonNode> field = i.next();
            JsonNode v = field.getValue();
            // The server also sends the fields that the model did not use: as null, empty or false.
            boolean unused = v.isNull() || (v.isBoolean() && !v.asBoolean()) || (v.isContainerNode() && v.isEmpty());
            if (!unused && !known.contains(field.getKey())) throw unsupported("'" + field.getKey() + "'");
        }
    }

    /** For things that cannot be recognised by their field name, such as the bucket in "age:10". */
    void refuseInNoiseMode(String what) {
        if (this.noise) throw unsupported(what);
    }

    private static UserError unsupported(String what) {
        return new UserError("Policy: " + what + " is not available in this privacy mode.");
    }

    /** Whether any dataset in the query is about people and needs noise. */
    static boolean protects(Query q) {
        return !charged(q).isEmpty();
    }

    /** The datasets this query must pay for: budget key -> name. The same file under two names pays once. */
    static Map<String, String> charged(Query q) {
        Map<String, String> datasets = new LinkedHashMap<>();
        for (int i = 0; i <= q.joins.size(); i++) {
            Catalog.Dataset d = q.source(i);
            if (d.protection != null) datasets.putIfAbsent(d.protection.budgetKey, d.name);
        }
        return datasets;
    }

    /** The rules for a query about people. They use the catalog only. */
    static void checkProtected(Query q) {
        if (q.main.protection == null) {
            // One person in a lookup table could be behind any number of rows of the main dataset.
            throw new UserError("Policy: a dataset about people must be the main dataset, not only a lookup dataset.");
        }
        for (Query.Join j : q.joins) {
            if (j.dataset.protection == null) continue;
            // It has no use here: every column is available without the join.
            if (j.dataset.protection.budgetKey.equals(q.main.protection.budgetKey)) {
                throw new UserError("Policy: data about people cannot be joined with itself in this privacy mode.");
            }
            // Matched on the person, every joined row is about one person, and the limits per person still hold.
            boolean samePerson = q.main.subject != null && j.dataset.subject != null && j.left.source == 0
                    && j.left.index == q.main.subject.index && j.rightKey == j.dataset.subject.index;
            if (!samePerson) throw new UserError("Policy: two datasets about people can only be joined on the person.");
        }
        for (Query.Aggregate a : q.aggregates) {
            switch (a.fn) {
                case "count": break;
                case "sum":
                case "avg":
                    if (a.ref.lower == null) {
                        throw new UserError("Policy: '" + a.fn + "' of '" + a.ref.label + "' needs a lowest and highest value, "
                                + "which the owner of the data has not set. You can group by it instead.");
                    }
                    break;
                case "min":
                case "max":
                    throw new UserError("Policy: '" + a.fn + "' is the value of one person, which noise cannot hide. "
                            + "Group by the column and count instead, if it is public.");
                default: throw unsupported("'" + a.fn + "'");
            }
        }
    }

    /** Last line of defence: an exact plan must never touch a dataset about people in noise mode. */
    static void requireExactAllowed(Query q) {
        if (protects(q)) throw new IllegalStateException("exact plan refused for a protected dataset");
    }
}
