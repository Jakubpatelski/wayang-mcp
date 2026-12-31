/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.WayangContext;
import org.apache.wayang.core.monitor.Monitor;
import org.apache.wayang.core.plan.executionplan.ExecutionPlan;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.java.Java;
import org.apache.wayang.spark.Spark;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;

/** Long-running Wayang process. Reads one JSON request per line on stdin, writes one JSON reply per line on stdout. */
public class Engine {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_REQUEST = 100_000;

    private final Catalog catalog;
    private final WayangContext wayang;
    private final NoisyQuery noisy;

    Engine(Catalog catalog) {
        this.catalog = catalog;
        this.noisy = new NoisyQuery(catalog, this::runPrivately);
        Configuration conf = new Configuration();
        conf.setProperty("wayang.core.monitor.enabled", "true"); // lets PlanCapture see the plan that runs
        conf.setProperty("wayang.core.log.enabled", "false");
        conf.setProperty("spark.ui.enabled", "false");
        conf.setProperty("spark.master", "local[*]");
        // Wayang's default for Flink is a one-thread test mode; this uses every core, like Spark above.
        conf.setProperty("wayang.flink.mode.run", "local");
        conf.setProperty("wayang.flink.parallelism", String.valueOf(Runtime.getRuntime().availableProcessors()));
        this.wayang = new WayangContext(conf);
        if (catalog.platforms.contains("java") && catalog.platforms.contains("spark")
                && catalog.datasets.values().stream().anyMatch(Engine::sparkCannotOpen)) {
            System.err.println("Spark cannot open CSV files if the path has a space or a letter such as å; "
                    + "continuing without Spark.");
            catalog.platforms.remove("spark");
        }
        for (String platform : new ArrayList<>(catalog.platforms)) {
            switch (platform) {
                case "java": this.wayang.register(Java.basicPlugin()); break;
                case "spark":
                    try {
                        this.wayang.register(Spark.basicPlugin());
                    } catch (NoClassDefFoundError e) { // the desktop extension leaves Spark out to stay small
                        System.err.println("Spark is not installed; continuing without it.");
                        catalog.platforms.remove(platform);
                    }
                    break;
                case "flink":
                    try {
                        this.wayang.register(new FlinkSupport());
                    } catch (NoClassDefFoundError e) { // left out of the desktop extension, like Spark
                        System.err.println("Flink is not installed; continuing without it.");
                        catalog.platforms.remove(platform);
                    }
                    break;
                default: throw new IllegalStateException("Unsupported platform in catalog: " + platform);
            }
        }
        if (catalog.datasets.values().stream().anyMatch(d -> d.kind == Sources.Kind.POSTGRES)) {
            this.wayang.register(org.apache.wayang.postgres.Postgres.plugin());
        }
        if (catalog.platforms.isEmpty()) throw new IllegalStateException("No platform in the catalog is available.");
        if (catalog.platforms.equals(List.of("flink"))) {
            if (catalog.datasets.values().stream().anyMatch(d -> d.kind == Sources.Kind.PARQUET)) {
                throw new IllegalStateException("Wayang cannot read Parquet files with Flink. "
                        + "Add \"java\" or \"spark\" to \"platforms\" in the catalog.");
            }
            // Wayang cannot send database rows to Flink directly; this lets it pass them on through Java. Only for Flink
            // alone: next to the other platforms it is not needed, and it made choosing a plan several times slower.
            this.wayang.register(Java.channelConversionPlugin());
        }
    }

    /** Wayang 1.2.0 gives Spark the encoded address, such as My%20Files, and Spark then looks for that name. */
    private static boolean sparkCannotOpen(Catalog.Dataset d) {
        return d.kind == Sources.Kind.CSV && d.url.chars().anyMatch(c -> c == '%' || c > 127);
    }

    public static void main(String[] args) throws Exception {
        // Wayang and Spark print to stdout, which would corrupt the reply stream.
        PrintStream replies = new PrintStream(System.out, true, StandardCharsets.UTF_8);
        System.setOut(System.err);
        // Database and Spark turn dates into this computer's time zone; in UTC they stay as they were stored.
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));

        Engine engine = new Engine(Catalog.load(Paths.get(args[0])));
        replies.println("{\"ready\":true}");
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        for (String line; (line = in.readLine()) != null; ) {
            Map<String, Object> reply;
            try {
                if (line.length() > MAX_REQUEST) throw new UserError("The question is too long.");
                reply = engine.handle(JSON.readTree(line));
            } catch (UserError e) {
                reply = Map.of("error", e.getMessage());
            } catch (Throwable t) {
                // Exception texts can quote data, so they stay in the local log.
                t.printStackTrace();
                // Whether a query fails or is too slow can depend on the data, so the server has one message for both.
                reply = Map.of("failed", true);
            }
            Csv.logDropped();
            replies.println(JSON.writeValueAsString(reply));
        }
        System.exit(0);
    }

    Map<String, Object> handle(JsonNode request) {
        this.catalog.privacy.checkRequest(request);
        switch (request.path("action").asText()) {
            case "list": return list();
            case "describe": return describe(request.path("dataset").asText());
            case "query": return query(new Query(this.catalog, request.path("query")));
            case "explain": return explain(new Query(this.catalog, request.path("query")));
            case "cluster": return cluster(new Clustering(this.catalog, request.path("query")));
            default: throw new UserError("Unknown action.");
        }
    }

    private Map<String, Object> list() {
        List<Object> datasets = new ArrayList<>();
        for (Catalog.Dataset d : this.catalog.datasets.values()) {
            datasets.add(ordered("name", d.name, "description", d.description));
        }
        return ordered("datasets", datasets);
    }

    private Map<String, Object> describe(String name) {
        Catalog.Dataset d = Query.dataset(this.catalog, name);
        List<Object> columns = new ArrayList<>();
        for (Catalog.Column c : d.columns.values()) {
            if (c.access == Catalog.Access.HIDDEN) continue;
            Map<String, Object> column = ordered("name", c.name, "type", c.type.name().toLowerCase(),
                    "access", c.access.name().toLowerCase(), "unique", c.unique, "description", c.description);
            // Whether values repeat is an exact fact about the people in the data.
            if (d.protection != null) column.remove("unique");
            if (d.protection != null && c.lower != null) {
                column.put("lower", c.lower);
                column.put("upper", c.upper);
            }
            columns.add(column);
        }
        Map<String, Object> reply = ordered("name", d.name, "description", d.description, "columns", columns,
                "min_group_size", this.catalog.minGroupSize);
        if (this.catalog.privacy.noise) reply.put("noisy", d.protection != null);
        if (d.protection != null) reply.put("privacy_budget", this.noisy.budget(d.protection.budgetKey));
        return reply;
    }

    private Map<String, Object> explain(Query q) {
        // Wayang's choice depends on the size of the data, and looking is free, so it could leak without limit.
        if (Privacy.protects(q)) throw new UserError("Policy: plans are not shown for data that is protected with noise.");
        Postgres.configure(this.wayang.getConfiguration(), q);
        q.requireSameColumns();
        ExecutionPlan plan = this.wayang.buildInitialExecutionPlan(
                "mcp-explain", Planner.plan(q, this.catalog.minGroupSize, new ArrayList<>()));
        return ordered("available_platforms", this.catalog.platforms, "stages", stages(plan.toJsonList()));
    }

    /** The platform and time depend on the data, so they go to the local log and not into a noisy answer. */
    private void runPrivately(WayangPlan plan) {
        PlanCapture capture = new PlanCapture();
        long start = System.nanoTime();
        Work.report(); // start at zero, also after a query that failed
        this.wayang.execute("mcp-noisy-query", capture, plan);
        List<Object> platforms = new ArrayList<>();
        capture.stages.forEach(s -> platforms.add(s.get("platform")));
        System.err.println("Noisy query ran on " + platforms + " in " + (System.nanoTime() - start) / 1_000_000 + " ms; "
                + Work.report());
    }

    private Map<String, Object> query(Query q) {
        Postgres.configure(this.wayang.getConfiguration(), q);
        q.requireSameColumns();
        if (Privacy.protects(q)) return this.noisy.run(q);
        int k = this.catalog.minGroupSize;
        Collection<Group> groups = Collections.synchronizedList(new ArrayList<>());
        PlanCapture capture = new PlanCapture();
        long start = System.nanoTime();
        this.wayang.execute("mcp-query", capture, Planner.plan(q, k, groups));
        q.requireSameColumns(); // the data could have been replaced meanwhile
        long millis = (System.nanoTime() - start) / 1_000_000;

        List<List<Object>> rows = new ArrayList<>();
        for (Group g : groups) {
            if (!g.people.enough(k)) continue;
            List<Object> row = new ArrayList<>();
            Collections.addAll(row, g.key);
            for (int i = 0; i < q.aggregates.size(); i++) {
                Query.Aggregate a = q.aggregates.get(i);
                Group.Cell c = g.cells[i];
                if (a.ref == null) row.add(g.rows);
                else if (!c.people.enough(k)) row.add(null); // enough rows, but too few of them have a value
                else row.add(result(a.fn, c));
            }
            rows.add(row);
        }

        List<String> labels = q.labels();
        sort(rows, q, labels);
        if (q.orderBy == null) sortByBucket(q, rows);
        boolean truncated = rows.size() > q.limit;
        List<List<Object>> released = truncated ? rows.subList(0, q.limit) : rows;
        // Not whether a group was left out: that would tell if a person with a certain value exists.
        Map<String, Object> reply = ordered("columns", labels, "rows", released,
                "truncated", truncated, "small_groups_suppressed", k > 1 ? "possibly" : false,
                "platforms_used", capture.platforms(), "wayang_ms", millis);
        // From here on only released rows are used, so a trend cannot reveal more than they do.
        if (q.trend) reply.put("trends", truncated ? "Not calculated: too many rows. Use wider buckets or filters."
                : Trend.of(q, released));
        return reply;
    }

    /** Without order_by, buckets come back in their natural order, oldest or lowest first. */
    private static void sortByBucket(Query q, List<List<Object>> rows) {
        for (int i = 0; i < q.groupBy.size(); i++) {
            if (q.groupBy.get(i).bucket == null) continue;
            int column = i;
            Comparator<Object> values = Comparator.nullsLast(Engine::compare);
            rows.sort((x, y) -> values.compare(x.get(column), y.get(column)));
            return;
        }
    }

    private Map<String, Object> cluster(Clustering c) {
        Postgres.configure(this.wayang.getConfiguration(), c.query);
        c.query.requireSameColumns();
        PlanCapture capture = new PlanCapture();
        long start = System.nanoTime();
        List<Map<String, Object>> groups = c.run(plan -> this.wayang.execute("mcp-cluster", capture, plan));
        c.query.requireSameColumns();
        long millis = (System.nanoTime() - start) / 1_000_000;
        return ordered("groups", groups, "note", c.note(), "platforms_used", capture.platforms(), "wayang_ms", millis);
    }

    static void sort(List<List<Object>> rows, Query q, List<String> labels) {
        if (q.orderBy == null) return;
        int i = labels.indexOf(q.orderBy);
        Comparator<Object> values = Engine::compare;
        rows.sort((x, y) -> {
            if (x.get(i) == null || y.get(i) == null) { // missing values last, either direction
                return Boolean.compare(x.get(i) == null, y.get(i) == null);
            }
            return q.descending ? values.compare(y.get(i), x.get(i)) : values.compare(x.get(i), y.get(i));
        });
    }

    private static Object result(String fn, Group.Cell c) {
        switch (fn) {
            case "count": return c.n;
            case "sum": return round(c.sum);
            case "avg": return round(c.sum / c.n);
            case "min": return c.min;
            default: return c.max;
        }
    }

    static double round(double d) {
        return Math.abs(d) < 1e13 ? Math.round(d * 100) / 100.0 : d;
    }

    static int compare(Object x, Object y) {
        if (x instanceof Number && y instanceof Number) {
            return Double.compare(((Number) x).doubleValue(), ((Number) y).doubleValue());
        }
        return x.toString().compareTo(y.toString());
    }

    @SuppressWarnings("rawtypes")
    private static List<Object> stages(List<Map> raw) {
        List<Object> stages = new ArrayList<>();
        for (Map stage : raw) {
            List<Object> operators = new ArrayList<>();
            for (Object op : (List) stage.get("operators")) {
                String cls = (String) ((Map) op).get("java_class");
                operators.add(cls.substring(cls.lastIndexOf('.') + 1));
            }
            stages.add(ordered("platform", stage.get("platform"), "operators", operators));
        }
        return stages;
    }

    static Map<String, Object> ordered(Object... pairs) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) m.put((String) pairs[i], pairs[i + 1]);
        return m;
    }

    /** Wayang hands its monitor the plan the optimizer chose; keep it so replies can say what really ran. */
    @SuppressWarnings("rawtypes")
    private static class PlanCapture extends Monitor {
        final List<Map> stages = new ArrayList<>();

        @Override
        public void initialize(Configuration config, String runId, List<Map> plan) {
            this.stages.addAll(plan); // clustering runs two plans
        }

        Set<Object> platforms() {
            Set<Object> platforms = new LinkedHashSet<>();
            this.stages.forEach(s -> platforms.add(s.get("platform")));
            return platforms;
        }

        @Override
        public void updateProgress(HashMap<String, Integer> progress) {
        }
    }
}
