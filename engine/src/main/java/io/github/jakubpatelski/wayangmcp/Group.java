/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import java.io.Serializable;
import java.util.Arrays;

/** Partial result for one group. Merging is associative, so any platform can combine groups in any order. */
public class Group implements Serializable {

    Object[] key;
    People people;
    long rows;
    Cell[] cells;
    int k;

    static class Cell implements Serializable {
        long n;
        double sum;
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        People people;
    }

    String keyString() {
        return keyString(this.key);
    }

    static String keyString(Object[] key) {
        StringBuilder b = new StringBuilder();
        for (Object o : key) {
            String s = String.valueOf(o);
            b.append(o == null ? "n" : "v").append(s.length()).append(':').append(s);
        }
        return b.toString();
    }

    static Group merge(Group a, Group b) {
        Group g = new Group();
        g.key = a.key;
        g.k = a.k;
        g.rows = a.rows + b.rows;
        g.people = People.merge(a.people, b.people, a.k);
        g.cells = new Cell[a.cells.length];
        for (int i = 0; i < g.cells.length; i++) {
            Cell x = a.cells[i], y = b.cells[i], c = new Cell();
            c.n = x.n + y.n;
            c.sum = x.sum + y.sum;
            c.min = Math.min(x.min, y.min);
            c.max = Math.max(x.max, y.max);
            c.people = People.merge(x.people, y.people, a.k);
            g.cells[i] = c;
        }
        return g;
    }

    @Override
    public String toString() {
        return Arrays.toString(this.key);
    }
}
