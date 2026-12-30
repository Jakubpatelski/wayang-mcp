/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.security.SecureRandom;

/**
 * Whole-number noise from the discrete Laplace distribution: P(x) is proportional to exp(-|x| / scale).
 *
 * <p>The textbook recipe (scale * log(random double)) is unsafe: a double cannot represent every number, and the gaps it
 * leaves can reveal the exact answer behind the noise (Mironov, 2012). So everything here uses exact whole numbers and
 * fractions. The method is Algorithm 2 of Canonne, Kamath and Steinke, "The Discrete Gaussian for Differential Privacy".
 */
final class Noise {

    /** Random numbers from the operating system's secure source, which cannot be predicted from earlier answers. */
    private static final SecureRandom RANDOM = new SecureRandom();

    /** The scale as an exact fraction, numerator / denominator. */
    private final BigInteger numerator;
    private final BigInteger denominator;

    /**
     * @param sensitivity the most that one person can change the exact result
     * @param epsilon     how much the whole question may leak
     * @param share       this result gets 1/share of that epsilon
     */
    Noise(long sensitivity, BigDecimal epsilon, long share) {
        if (sensitivity < 1 || epsilon.signum() <= 0 || share < 1) throw new IllegalArgumentException("bad noise scale");
        // scale = sensitivity / (epsilon / share), with epsilon = unscaled / 10^digits
        BigDecimal e = epsilon.setScale(Math.max(epsilon.scale(), 0));
        this.numerator = BigInteger.valueOf(sensitivity).multiply(BigInteger.valueOf(share)).multiply(BigInteger.TEN.pow(e.scale()));
        this.denominator = e.unscaledValue();
    }

    double scale() {
        return new BigDecimal(this.numerator).doubleValue() / new BigDecimal(this.denominator).doubleValue();
    }

    /** In at least 95 of 100 cases the noise is at most this large. With 0.025 instead of 0.05: 97.5 of 100. */
    double margin(double chanceOfMore) {
        return Math.ceil(scale() * Math.log(1 / chanceOfMore));
    }

    long addTo(long exact) {
        return BigInteger.valueOf(exact).add(sample()).longValueExact();
    }

    BigInteger sample() {
        while (true) {
            // x is geometric with P(x) proportional to exp(-x / numerator), built from a remainder u and a quotient v.
            BigInteger u = uniform(this.numerator);
            if (!trueWithChanceExpMinus(u, this.numerator)) continue;
            BigInteger v = BigInteger.ZERO;
            while (trueWithChanceExpMinus(BigInteger.ONE, BigInteger.ONE)) v = v.add(BigInteger.ONE);
            BigInteger x = u.add(this.numerator.multiply(v)).divide(this.denominator);
            boolean negative = RANDOM.nextBoolean();
            if (negative && x.signum() == 0) continue; // otherwise 0 would be counted twice, as +0 and -0
            return negative ? x.negate() : x;
        }
    }

    /** True with chance exp(-a/b), for 0 <= a/b <= 1, without ever computing exp. */
    private static boolean trueWithChanceExpMinus(BigInteger a, BigInteger b) {
        long k = 1;
        while (uniform(b.multiply(BigInteger.valueOf(k))).compareTo(a) < 0) k++;
        return k % 2 == 1;
    }

    /** A whole number from 0 to limit - 1, each equally likely. */
    private static BigInteger uniform(BigInteger limit) {
        int bits = limit.subtract(BigInteger.ONE).bitLength();
        BigInteger r;
        do r = new BigInteger(bits, RANDOM); while (r.compareTo(limit) >= 0);
        return r;
    }

    static byte[] seed() {
        byte[] seed = new byte[32];
        RANDOM.nextBytes(seed);
        return seed;
    }
}
