/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.operators.CollectionSource;
import org.apache.wayang.basic.operators.FilterOperator;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.basic.operators.MapOperator;
import org.apache.wayang.basic.operators.ReduceByOperator;
import org.apache.wayang.basic.operators.RepeatOperator;
import org.apache.wayang.core.function.ExecutionContext;
import org.apache.wayang.core.function.FunctionDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * Finds groups of similar people with k-means, written as a Wayang loop.
 *
 * <p>Wayang 1.2.0 has its own KMeansOperator, but it runs only on Spark (through Spark ML) and gives only the centres.
 * A loop of ordinary operators runs on every platform, and also counts the people in each cluster.
 *
 * <p>Privacy: only PUBLIC columns are allowed. Clusters are made from the values themselves, so clustering an
 * AGGREGATE column would be like filtering on it: one very high salary gets a cluster of its own, and the total minus
 * the other clusters is that salary, even if the small cluster is left out.
 */
final class Clustering {

    private static final int MAX_K = 10;
    private static final int MAX_COLUMNS = 5;
    private static final int MAX_ITERATIONS = 30;
    private static final int SAMPLE = 500;
    private static final int SEED = 42;

    private final int k;
    private final int iterations;
    private final int minGroupSize;
    /** The same request as a query for averages, so that the normal checks and file reading apply. */
    private final Query query;

    Clustering(Catalog catalog, JsonNode json) {
        if (!catalog.features.contains("clustering")) throw new UserError("Clustering is not switched on.");
        catalog.privacy.refuseInNoiseMode("clustering");
        this.minGroupSize = catalog.minGroupSize;
        this.k = limited(json, "k", 3, 2, MAX_K);
        this.iterations = limited(json, "iterations", 10, 1, MAX_ITERATIONS);

        ObjectNode averages = new ObjectMapper().createObjectNode();
        averages.set("dataset", json.path("dataset"));
        averages.set("filters", json.path("filters"));
        for (JsonNode c : json.path("columns")) {
            averages.withArray("aggregates").addObject().put("fn", "avg").put("column", c.asText());
        }
        int columns = json.path("columns").size();
        if (columns < 1 || columns > MAX_COLUMNS) throw new UserError("Choose 1 to " + MAX_COLUMNS + " columns.");
        this.query = new Query(catalog, averages);
        for (Query.Aggregate a : this.query.aggregates) {
            if (this.query.main.columns.get(a.ref.label).access != Catalog.Access.PUBLIC) {
                throw new UserError("Policy: cannot cluster on '" + a.ref.label + "' (aggregate only).");
            }
        }
    }

    private static int limited(JsonNode json, String name, int standard, int min, int max) {
        int value = json.path(name).asInt(standard);
        if (value < min || value > max) throw new UserError("'" + name + "' must be from " + min + " to " + max + ".");
        return value;
    }

    /** Always the same text: saying "a small group was left out" would point at the few people in it. */
    String note() {
        return "Up to " + this.k + " groups. Groups with fewer than " + this.minGroupSize + " people are never shown, some "
                + "groups can turn out empty, and people without a value in every column are skipped. "
                + "Sizes are rounded to a multiple of " + this.minGroupSize + ".";
    }

    /** Two Wayang jobs: one to learn the scale of the columns and choose starting centres, one for k-means itself. */
    List<Map<String, Object>> run(Consumer<WayangPlan> wayang) {
        Collection<Profile> profiles = Collections.synchronizedList(new ArrayList<>());
        wayang.accept(profilePlan(profiles));
        List<Map<String, Object>> groups = new ArrayList<>();
        if (profiles.isEmpty()) return groups;
        Profile profile = profiles.iterator().next();
        if (profile.people < this.minGroupSize) return groups;

        double[] scale = profile.scale();
        Collection<Cluster> clusters = Collections.synchronizedList(new ArrayList<>());
        wayang.accept(kMeansPlan(startingCentres(profile, scale), scale, clusters));

        List<Cluster> large = new ArrayList<>();
        for (Cluster c : clusters) if (c.people >= this.minGroupSize) large.add(c);
        // Sorted by average, so the order does not show at which place a cluster is missing.
        large.sort(Comparator.comparingDouble(c -> c.sums[0] / c.people));
        for (Cluster c : large) {
            Map<String, Object> averages = new LinkedHashMap<>();
            for (int i = 0; i < c.sums.length; i++) {
                averages.put(this.query.aggregates.get(i).ref.label, Engine.round(c.sums[i] / c.people));
            }
            // Exact sizes could be subtracted from the total to count the people who were left out.
            long size = Math.round((double) c.people / this.minGroupSize) * this.minGroupSize;
            groups.add(Engine.ordered("size_rounded", size, "averages", averages));
        }
        return groups;
    }

    // Wayang plans

    private WayangPlan profilePlan(Collection<Profile> out) {
        MapOperator<Person, Profile> start = new MapOperator<>(Profile::new, Person.class, Profile.class);
        ReduceByOperator<Profile, Integer> reduce =
                new ReduceByOperator<>(p -> 0, Profile::merge, Integer.class, Profile.class);
        LocalCallbackSink<Profile> sink = LocalCallbackSink.createCollectingSink(out, Profile.class);
        people().connectTo(0, start, 0);
        start.connectTo(0, reduce, 0);
        reduce.connectTo(0, sink, 0);
        return new WayangPlan(sink);
    }

    /** The centres go round in the loop; the people stay where they are and are sent to the nearest centre each time. */
    private WayangPlan kMeansPlan(List<Centre> start, double[] scale, Collection<Cluster> out) {
        ReduceByOperator<Person, String> people = people();
        CollectionSource<Centre> source = new CollectionSource<>(start, Centre.class);
        RepeatOperator<Centre> loop = new RepeatOperator<>(this.iterations, Centre.class);
        loop.initialize(source, 0);

        ReduceByOperator<Cluster, Integer> clusters = clusters(people, scale, loop, RepeatOperator.ITERATION_OUTPUT_INDEX);
        MapOperator<Cluster, Centre> move = new MapOperator<>(c -> c.centre(scale), Cluster.class, Centre.class);
        clusters.connectTo(0, move, 0);
        loop.endIteration(move, 0);

        ReduceByOperator<Cluster, Integer> result = clusters(people, scale, loop, RepeatOperator.FINAL_OUTPUT_INDEX);
        LocalCallbackSink<Cluster> sink = LocalCallbackSink.createCollectingSink(out, Cluster.class);
        result.connectTo(0, sink, 0);
        return new WayangPlan(sink);
    }

    /** Send every person to the nearest centre, and add up each cluster. */
    private static ReduceByOperator<Cluster, Integer> clusters(ReduceByOperator<Person, String> people, double[] scale,
                                                               RepeatOperator<Centre> loop, int centres) {
        MapOperator<Person, Cluster> assign = new MapOperator<>(
                new TransformationDescriptor<>(new Assign(scale), Person.class, Cluster.class));
        ReduceByOperator<Cluster, Integer> sum =
                new ReduceByOperator<>(c -> c.id, Cluster::merge, Integer.class, Cluster.class);
        people.connectTo(0, assign, 0);
        loop.broadcastTo(centres, assign, "centres");
        assign.connectTo(0, sum, 0);
        return sum;
    }

    /**
     * One point per person, at the average of that person's rows. So nobody is in two clusters, and someone with many
     * rows counts once. Rows without a person, or with a missing value, are skipped.
     */
    private ReduceByOperator<Person, String> people() {
        int columns = this.query.aggregates.size();
        List<Query.Ref> refs = new ArrayList<>();
        this.query.aggregates.forEach(a -> refs.add(a.ref));
        Catalog.Column subject = this.query.main.subject;
        FilterOperator<Record> complete = new FilterOperator<>(r -> {
            if (r.getField(0) == null) return false;
            for (int i = 0; i < columns; i++) if (r.getField(2 + i) == null) return false;
            return true;
        }, Record.class);
        MapOperator<Record, Person> toPerson = new MapOperator<>(r -> new Person(r, columns), Record.class, Person.class);
        ReduceByOperator<Person, String> perPerson =
                new ReduceByOperator<>(p -> p.id, Person::merge, String.class, Person.class);
        Planner.scan(this.query, 0, refs, subject == null ? -1 : subject.index, -1).connectTo(0, complete, 0);
        complete.connectTo(0, toPerson, 0);
        toPerson.connectTo(0, perPerson, 0);
        return perPerson;
    }

    // Starting centres

    /**
     * k-means++: each next centre is a random person, more likely one far from the centres so far. The best of 20 tries
     * is used. The seed is fixed, so the same question gets the same answer.
     */
    private List<Centre> startingCentres(Profile profile, double[] scale) {
        List<double[]> points = new ArrayList<>();
        List<Long> weights = new ArrayList<>();
        for (Sampled s : profile.sample.values()) {
            points.add(scaled(s.values, scale));
            weights.add(s.people);
        }
        Random random = new Random(SEED);
        List<Centre> best = null;
        double bestCost = Double.POSITIVE_INFINITY;
        for (int attempt = 0; attempt < 20; attempt++) {
            List<Centre> centres = new ArrayList<>();
            double[] cost = new double[points.size()];
            for (int i = 0; i < cost.length; i++) cost[i] = weights.get(i);
            double total = sum(cost);
            while (centres.size() < this.k && total > 0) { // total is 0 when every different point is a centre
                double[] chosen = points.get(pick(cost, random.nextDouble() * total));
                centres.add(new Centre(centres.size(), chosen));
                for (int i = 0; i < cost.length; i++) {
                    double d = weights.get(i) * distance(points.get(i), chosen);
                    cost[i] = centres.size() == 1 ? d : Math.min(cost[i], d);
                }
                total = sum(cost);
            }
            if (best == null || total < bestCost) {
                best = centres;
                bestCost = total;
            }
        }
        return best;
    }

    private static int pick(double[] weights, double target) {
        int last = 0;
        for (int i = 0; i < weights.length; i++) {
            if (weights[i] <= 0) continue;
            last = i;
            target -= weights[i];
            if (target < 0) break;
        }
        return last;
    }

    private static double sum(double[] values) {
        double sum = 0;
        for (double v : values) sum += v;
        return sum;
    }

    /** Without scaling, a column with large numbers (income) would drown one with small numbers (age). */
    private static double[] scaled(double[] values, double[] scale) {
        double[] v = values.clone();
        for (int i = 0; i < v.length; i++) v[i] /= scale[i];
        return v;
    }

    private static double distance(double[] a, double[] b) {
        double sum = 0;
        for (int i = 0; i < a.length; i++) sum += (a[i] - b[i]) * (a[i] - b[i]);
        return sum;
    }

    private static double[] add(double[] a, double[] b) {
        double[] sum = a.clone();
        for (int i = 0; i < sum.length; i++) sum[i] += b[i];
        return sum;
    }

    // Data that flows through the plans. None of it leaves the engine, except averages of large clusters.

    static class Person implements Serializable {
        final String id;
        final double[] sums;
        final long rows;

        Person(String id, double[] sums, long rows) {
            this.id = id;
            this.sums = sums;
            this.rows = rows;
        }

        Person(Record r, int columns) {
            this((String) r.getField(0), new double[columns], 1);
            for (int i = 0; i < columns; i++) this.sums[i] = (Double) r.getField(2 + i);
        }

        static Person merge(Person a, Person b) {
            return new Person(a.id, add(a.sums, b.sums), a.rows + b.rows);
        }

        double[] averages() {
            double[] v = this.sums.clone();
            for (int i = 0; i < v.length; i++) v[i] /= this.rows;
            return v;
        }
    }

    static class Centre implements Serializable {
        final int id;
        final double[] position;

        Centre(int id, double[] position) {
            this.id = id;
            this.position = position;
        }
    }

    static class Cluster implements Serializable {
        final int id;
        final double[] sums;
        final long people;

        Cluster(int id, double[] sums, long people) {
            this.id = id;
            this.sums = sums;
            this.people = people;
        }

        static Cluster merge(Cluster a, Cluster b) {
            return new Cluster(a.id, add(a.sums, b.sums), a.people + b.people);
        }

        Centre centre(double[] scale) {
            double[] averages = this.sums.clone();
            for (int i = 0; i < averages.length; i++) averages[i] /= this.people;
            return new Centre(this.id, scaled(averages, scale));
        }
    }

    /** Wayang calls open() before each round and hands over the current centres. */
    static class Assign implements FunctionDescriptor.ExtendedSerializableFunction<Person, Cluster> {
        private final double[] scale;
        private List<Centre> centres;

        Assign(double[] scale) {
            this.scale = scale;
        }

        @Override
        public void open(ExecutionContext context) {
            this.centres = new ArrayList<>(context.<Centre>getBroadcast("centres"));
            this.centres.sort(Comparator.comparingInt(c -> c.id)); // ties go to the same centre on every platform
        }

        @Override
        public Cluster apply(Person person) {
            double[] values = person.averages();
            double[] position = scaled(values, this.scale);
            int nearest = this.centres.get(0).id;
            double best = Double.POSITIVE_INFINITY;
            for (Centre c : this.centres) {
                double d = distance(position, c.position);
                if (d < best) {
                    best = d;
                    nearest = c.id;
                }
            }
            return new Cluster(nearest, values, 1);
        }
    }

    static class Sampled implements Serializable {
        final double[] values;
        final long people;

        Sampled(double[] values, long people) {
            this.values = values;
            this.people = people;
        }
    }

    /**
     * What is needed before the loop: the spread of each column, and a sample to choose starting centres from.
     * The sample keeps the points with the smallest hash. That is as good as random, but the same on every platform.
     */
    static class Profile implements Serializable {
        long people;
        double[] sums;
        double[] squares;
        TreeMap<Long, Sampled> sample = new TreeMap<>();

        private Profile() {
        }

        Profile(Person person) {
            double[] v = person.averages();
            this.people = 1;
            this.sums = v;
            this.squares = v.clone();
            for (int i = 0; i < v.length; i++) this.squares[i] *= v[i];
            long hash = SEED;
            for (double d : v) hash = mix(hash ^ Double.doubleToLongBits(d + 0.0)); // + 0.0 turns -0.0 into 0.0
            this.sample.put(hash, new Sampled(v, 1));
        }

        static Profile merge(Profile a, Profile b) {
            Profile p = new Profile();
            p.people = a.people + b.people;
            p.sums = add(a.sums, b.sums);
            p.squares = add(a.squares, b.squares);
            Profile big = a.sample.size() >= b.sample.size() ? a : b, small = big == a ? b : a;
            if (big.sample.size() >= SAMPLE && small.sample.firstKey() > big.sample.lastKey()) {
                p.sample = big.sample; // the usual case in a large file: nothing to add, so skip the copy
                return p;
            }
            p.sample = new TreeMap<>(big.sample);
            small.sample.forEach((hash, s) -> p.sample.merge(hash, s, (x, y) -> new Sampled(x.values, x.people + y.people)));
            while (p.sample.size() > SAMPLE) p.sample.pollLastEntry();
            return p;
        }

        /** The standard deviation of each column; 1 for a column in which everyone has the same value. */
        double[] scale() {
            double[] scale = new double[this.sums.length];
            for (int i = 0; i < scale.length; i++) {
                double mean = this.sums[i] / this.people;
                double deviation = Math.sqrt(this.squares[i] / this.people - mean * mean);
                scale[i] = deviation > 0 && Double.isFinite(deviation) ? deviation : 1;
            }
            return scale;
        }

        /** Spreads similar numbers evenly (the last step of the SplitMix64 generator). */
        private static long mix(long z) {
            z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
            z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
            return z ^ (z >>> 31);
        }
    }
}
