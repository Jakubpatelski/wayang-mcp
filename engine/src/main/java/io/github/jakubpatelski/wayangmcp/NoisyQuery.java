/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Answers a query about people with differential privacy: pay from the budget, let Wayang add up limited amounts per
 * person, add noise, and leave out groups whose noisy number of people is small.
 *
 * <p>The epsilon of one question is divided over everything that looks at the data: one share for the number of people
 * per group, which decides what is shown, and one share per aggregate. An average uses two half shares.
 * Everything after the noise (rounding, sorting, limit, averages, margins) uses noisy numbers only and leaks nothing more.
 */
final class NoisyQuery {

    /** Per question, the chance that a group is shown although one person alone could make it appear. */
    static final double DELTA = 1e-6;

    /** Longer than most questions on Java Streams take, and short enough not to annoy. */
    private static final long TIME_STEP_MILLIS = 500;

    private static final ObjectMapper JSON = new ObjectMapper();

    /** A finished answer, before sorting and limiting. */
    private static final class Answer {
        /** Group values, then aggregates, then the margin of each aggregate. */
        final List<List<Object>> rows = new ArrayList<>();
        long smallestGroup;
    }

    /** Always the same text, so it says nothing about the data. */
    private static final String NOTE = "Numbers of people close to groups_shown_from_about are probably too high, by more "
            + "than margin_95 says: smaller groups are only seen when their noise happened to be large.";

    private final Catalog catalog;
    private final Privacy privacy;
    private final Consumer<WayangPlan> wayang;
    /**
     * Earlier answers. Asking again returns the same answer for free: it repeats what is already known, while new noise
     * would let someone average the noise away. Not kept on disk; after a restart a repeat is a new, paid question.
     */
    private final Map<String, Answer> answers = new HashMap<>();

    NoisyQuery(Catalog catalog, Consumer<WayangPlan> wayang) {
        this.catalog = catalog;
        this.privacy = catalog.privacy;
        this.wayang = wayang;
    }

    Map<String, Object> run(Query q) {
        Privacy.checkProtected(q);
        String question = question(q);
        Answer answer = this.answers.get(question);
        boolean repeated = answer != null;
        if (!repeated) {
            this.privacy.budget.spend(Privacy.charged(q), this.privacy.epsilonPerQuery); // always before looking at data
            long start = System.nanoTime();
            try {
                answer = answer(q);
            } finally {
                waitForNextStep(start);
            }
            this.answers.put(question, answer);
        }
        return reply(q, answer, repeated);
    }

    /**
     * Reply only after a whole number of steps, also when the question fails. Most questions on small data then take the
     * same time, whatever is in the data. This makes measuring harder, but not impossible: work that takes longer
     * than a step still shows as an extra step.
     */
    private static void waitForNextStep(long start) {
        long step = TIME_STEP_MILLIS * 1_000_000;
        long wait = step - (System.nanoTime() - start) % step;
        try {
            Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private Answer answer(Query q) {
        Privacy.Protection limits = q.main.protection;
        ArrayList<PersonPlanner.Measure> measures = new ArrayList<>();
        q.aggregates.forEach(a -> measures.add(new PersonPlanner.Measure(a)));
        Collection<PersonPlanner.Part> parts = Collections.synchronizedList(new ArrayList<>());
        this.wayang.accept(PersonPlanner.plan(q, measures, limits, parts));
        q.requireSameColumns(); // the data could have been replaced meanwhile

        List<PersonPlanner.Part> groups = new ArrayList<>(parts);
        // Without this, "no answer at all" would say for certain that nobody matches the filters.
        if (q.groupBy.isEmpty() && groups.isEmpty()) groups.add(new PersonPlanner.Part(new Object[0], measures.size()));
        // The order in which groups arrive can depend on groups that are left out.
        groups.sort((a, b) -> compareKeys(a.key, b.key));
        return addNoise(q.aggregates, measures, limits, groups);
    }

    private Answer addNoise(List<Query.Aggregate> aggregates, List<PersonPlanner.Measure> measures,
                            Privacy.Protection limits, List<PersonPlanner.Part> groups) {
        BigDecimal epsilon = this.privacy.epsilonPerQuery;
        // If a person counts for one row, a plain count is the number of people, which is measured anyway.
        boolean countIsPeople = limits.maxRows == 1;
        long shares = 1;
        for (Query.Aggregate a : aggregates) if (a.ref != null || !countIsPeople) shares++;
        // A person can change up to maxGroups groups, by up to maxRows rows in each.
        long g = limits.maxGroups;
        long rows = g * limits.maxRows;

        Noise people = new Noise(g, epsilon, shares);
        Answer answer = new Answer();
        // Groups with fewer than k people, or with only one, are shown with a chance of at most DELTA.
        answer.smallestGroup = Math.max(1, this.catalog.minGroupSize - 1)
                + (long) Math.ceil(people.scale() * Math.log(g / DELTA));

        for (PersonPlanner.Part part : groups) {
            long noisyPeople = people.addTo(part.people);
            if (noisyPeople < answer.smallestGroup) continue;
            List<Object> row = new ArrayList<>(Arrays.asList(part.key));
            List<Object> margins = new ArrayList<>();
            for (int i = 0; i < aggregates.size(); i++) {
                PersonPlanner.Measure m = measures.get(i);
                switch (aggregates.get(i).fn) {
                    case "count": {
                        boolean free = aggregates.get(i).ref == null && countIsPeople;
                        Noise noise = free ? people : new Noise(rows, epsilon, shares);
                        row.add(Math.max(0, free ? noisyPeople : noise.addTo(part.n[i])));
                        margins.add((long) noise.margin(0.05));
                        break;
                    }
                    case "sum": {
                        Noise noise = new Noise(rows * m.maxSteps, epsilon, shares);
                        double margin = noise.margin(0.05) * m.step;
                        double sum = noise.addTo(part.steps[i]) * m.step;
                        if (m.lower >= 0) sum = Math.max(0, sum);
                        row.add(round(sum, margin, RoundingMode.HALF_UP));
                        margins.add(round(margin, margin, RoundingMode.CEILING));
                        break;
                    }
                    case "avg": {
                        Noise sumNoise = new Noise(rows * m.maxSteps, epsilon, 2 * shares);
                        Noise countNoise = new Noise(rows, epsilon, 2 * shares);
                        double distance = sumNoise.addTo(part.steps[i]) * m.step; // total distance from the middle
                        double count = countNoise.addTo(part.n[i]);
                        // Both are right in 97.5 of 100 cases, so together in at least 95.
                        double sumMargin = sumNoise.margin(0.025) * m.step;
                        double countMargin = countNoise.margin(0.025);
                        if (count <= countMargin) { // the true count could be 0: no sensible average
                            row.add(null);
                            margins.add(null);
                            break;
                        }
                        double average = distance / count;
                        double margin = Math.min(m.upper - m.lower,
                                (sumMargin + countMargin * Math.abs(average)) / (count - countMargin));
                        double inside = Math.max(m.lower, Math.min(m.upper, m.offset + average));
                        row.add(round(inside, margin, RoundingMode.HALF_UP));
                        margins.add(round(margin, margin, RoundingMode.CEILING));
                        break;
                    }
                    default: throw new IllegalStateException("no noise defined for this aggregate");
                }
            }
            row.addAll(margins);
            answer.rows.add(row);
        }
        return answer;
    }

    private Map<String, Object> reply(Query q, Answer answer, boolean repeated) {
        List<String> labels = q.labels();
        List<List<Object>> rows = new ArrayList<>(answer.rows);
        Engine.sort(rows, q, labels);
        boolean truncated = rows.size() > q.limit;
        if (truncated) rows = rows.subList(0, q.limit);

        List<List<Object>> shown = new ArrayList<>();
        rows.forEach(r -> shown.add(r.subList(0, labels.size())));
        Map<String, Object> margins = new LinkedHashMap<>();
        for (int i = q.groupBy.size(); i < labels.size(); i++) {
            List<Object> column = new ArrayList<>();
            for (List<Object> r : rows) column.add(r.get(i + q.aggregates.size()));
            margins.put(labels.get(i), column);
        }
        Map<String, Object> budgets = new LinkedHashMap<>();
        Privacy.charged(q).forEach((key, name) -> budgets.put(name, budget(key)));

        Privacy.Protection limits = q.main.protection;
        // Nothing here may depend on what was left out. The platform and the time do, so they go to the local log only.
        return Engine.ordered("columns", labels, "rows", shown, "truncated", truncated,
                "noisy", true, "margin_95", margins,
                "small_groups_suppressed", "possibly", "groups_shown_from_about", answer.smallestGroup, "note", NOTE,
                "one_person_counts_for_at_most", Engine.ordered("rows_per_group", limits.maxRows, "groups", limits.maxGroups),
                "repeated_answer", repeated, "privacy_budget", budgets);
    }

    /** What is left to ask about one dataset. It depends on the questions only, not on the data. */
    Map<String, Object> budget(String key) {
        BigDecimal left = this.privacy.budget.remaining(key);
        return Engine.ordered("remaining", left, "total", this.privacy.epsilonBudget,
                "per_question", this.privacy.epsilonPerQuery,
                "questions_left", Math.min(this.privacy.budget.questionsLeft(key),
                        left.divideToIntegralValue(this.privacy.epsilonPerQuery).longValue()));
    }

    /** The same text for the same question. Sorting and limit are not in it: they do not need the data again. */
    private static String question(Query q) {
        List<String> filters = new ArrayList<>();
        for (Query.Filter f : q.filters) filters.add(json(Arrays.asList(f.ref.label, f.op, f.values)));
        Collections.sort(filters);
        List<Object> all = new ArrayList<>(Arrays.asList(q.main.name, fileState(q.main), filters, q.groupBy.size(), q.labels()));
        for (Query.Join j : q.joins) all.addAll(Arrays.asList(j.dataset.name, fileState(j.dataset), j.left.label, j.rightKey));
        return json(all);
    }

    private static String json(Object o) {
        try {
            return JSON.writeValueAsString(o);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Changes when the file changes, so that new data gives a new answer (and costs budget again). */
    private static String fileState(Catalog.Dataset d) {
        // A database table does not say when it changed. (It can only be a lookup table that is not about people.) The
        // stored answer is then repeated until a restart. That can be out of date, but it reveals nothing new.
        if (d.file == null) return "database";
        try {
            return Files.getLastModifiedTime(d.file) + "/" + Files.size(d.file);
        } catch (Exception e) {
            return "unknown";
        }
    }

    /** Drop digits that are only noise: with a margin of 980, show 51230 and not 51234.56. */
    private static double round(double value, double margin, RoundingMode mode) {
        int digits = 1 - (int) Math.floor(Math.log10(margin));
        return new BigDecimal(value).setScale(digits, mode).doubleValue();
    }

    private static int compareKeys(Object[] a, Object[] b) {
        for (int i = 0; i < a.length; i++) {
            if (a[i] == null || b[i] == null) {
                if (a[i] != b[i]) return a[i] == null ? 1 : -1;
                continue;
            }
            int c = Engine.compare(a[i], b[i]);
            if (c != 0) return c;
        }
        return 0;
    }
}
