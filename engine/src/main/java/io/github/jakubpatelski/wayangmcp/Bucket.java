/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;

/** Puts a date or number into a coarser group: a year, quarter, month, or a range of fixed width. */
class Bucket implements Serializable {

    private enum Unit { YEAR, QUARTER, MONTH, WIDTH }

    private final Unit unit;
    /** Only for WIDTH. A BigDecimal, because in doubles 0.3 / 0.1 is just below 3. */
    private final BigDecimal width;

    private Bucket(Unit unit, BigDecimal width) {
        this.unit = unit;
        this.width = width;
    }

    /** Null if the text is not a bucket size; then the colon was simply part of a column name. */
    static Bucket parse(String text) {
        switch (text) {
            case "year": return new Bucket(Unit.YEAR, null);
            case "quarter": return new Bucket(Unit.QUARTER, null);
            case "month": return new Bucket(Unit.MONTH, null);
            default:
        }
        if (!text.matches("[0-9]{1,12}([.][0-9]{1,6})?")) return null;
        BigDecimal width = new BigDecimal(text);
        if (width.signum() == 0) throw new UserError("A bucket width must be larger than 0.");
        return new Bucket(Unit.WIDTH, width);
    }

    boolean forNumbers() {
        return this.unit == Unit.WIDTH;
    }

    /** "2024", "2024-Q1", "2024-03", or the lower end of a number range. Null if the value is missing or not a date. */
    Object of(Object value) {
        if (value == null) return null;
        if (this.unit == Unit.WIDTH) {
            BigDecimal number = BigDecimal.valueOf((Double) value);
            return number.divide(this.width, 0, RoundingMode.FLOOR).multiply(this.width).doubleValue();
        }
        String text = (String) value;
        // A time may follow the date. It is ignored, and so is its time zone.
        if (text.length() > 10 && text.charAt(10) != 'T' && text.charAt(10) != ' ') return null;
        LocalDate date;
        try {
            date = LocalDate.parse(text.substring(0, Math.min(10, text.length())));
        } catch (DateTimeParseException e) {
            return null;
        }
        String year = String.format("%04d", date.getYear());
        switch (this.unit) {
            case YEAR: return year;
            case QUARTER: return year + "-Q" + ((date.getMonthValue() + 2) / 3);
            default: return year + String.format("-%02d", date.getMonthValue());
        }
    }

    /** The bucket's place on the time or number line. Neighbours differ by 1, so left-out buckets still count as a step. */
    double position(Object bucket) {
        if (this.unit == Unit.WIDTH) return Math.rint((Double) bucket / this.width.doubleValue());
        String text = (String) bucket;
        int year = Integer.parseInt(text.substring(0, 4));
        switch (this.unit) {
            case YEAR: return year;
            case QUARTER: return year * 4 + Integer.parseInt(text.substring(6));
            default: return year * 12 + Integer.parseInt(text.substring(5));
        }
    }
}
