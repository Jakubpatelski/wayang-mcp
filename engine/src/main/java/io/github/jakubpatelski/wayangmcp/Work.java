/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import java.util.concurrent.atomic.LongAdder;

/**
 * Counts the work of a noisy query, because time can reveal what noise hides. The amount of work should not depend much
 * on whether one person matches. The numbers go to the local log only; the tests compare them.
 */
final class Work {

    static final LongAdder FILTER_TESTS = new LongAdder();
    static final LongAdder JOINED_ROWS = new LongAdder();

    private Work() {
    }

    static String report() {
        return "filter tests: " + FILTER_TESTS.sumThenReset() + ", joined rows: " + JOINED_ROWS.sumThenReset();
    }
}
