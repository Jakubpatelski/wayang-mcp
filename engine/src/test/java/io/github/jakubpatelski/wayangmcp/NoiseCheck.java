/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

/**
 * Compares many noise samples with the formula of the discrete Laplace distribution. Started by tests/test_privacy.py.
 * All limits are at least 6 standard deviations wide, so a correct program fails less than once in a million runs.
 */
public class NoiseCheck {

    public static void main(String[] args) {
        distribution(new Noise(1, new BigDecimal("0.5"), 1), 2);
        distribution(new Noise(3, new BigDecimal("0.7"), 2), 6 / 0.7);
        size(new Noise(1L << 30, new BigDecimal("0.25"), 3), 3.0 * (1L << 30) / 0.25);
        System.out.println("noise: all checks passed");
    }

    private static void distribution(Noise noise, double scale) {
        int n = 200_000;
        Map<Long, Integer> seen = new HashMap<>();
        for (int i = 0; i < n; i++) seen.merge(noise.addTo(0), 1, Integer::sum);
        double p = Math.exp(-1 / scale);
        for (long x = -8; x <= 8; x++) {
            double want = (1 - p) / (1 + p) * Math.pow(p, Math.abs(x));
            double got = seen.getOrDefault(x, 0) / (double) n;
            check(Math.abs(got - want) < 6 * Math.sqrt(want / n), "P(" + x + ") is " + got + ", expected " + want);
        }
    }

    /** For a large scale, the average size of the noise equals the scale. */
    private static void size(Noise noise, double scale) {
        int n = 50_000;
        double sum = 0, absolute = 0;
        for (int i = 0; i < n; i++) {
            double x = noise.addTo(0);
            sum += x / n;
            absolute += Math.abs(x) / n;
        }
        check(Math.abs(absolute / scale - 1) < 6 / Math.sqrt(n), "average size " + absolute + ", expected " + scale);
        check(Math.abs(sum / scale) < 9 / Math.sqrt(n), "the noise is not centred: " + sum);
    }

    private static void check(boolean ok, String problem) {
        if (!ok) throw new AssertionError(problem);
    }
}
