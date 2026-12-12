package org.pangrova.planner.type;

import org.apache.calcite.util.TimeString;

import java.time.LocalTime;

/** Exact planner TIME conversion between neutral Java values and the pinned Calcite representation. */
public final class CalciteTimeValues {
    private CalciteTimeValues() {}

    /** The typed SDK constructor correctly normalizes all-zero fractional seconds. */
    public static TimeString encode(LocalTime time) {
        return new TimeString(time.getHour(), time.getMinute(), time.getSecond()).withNanos(time.getNano());
    }

    /** Read the exact local value even when Calcite's string constructor retains an empty fraction. */
    public static LocalTime decode(TimeString time) {
        String text = time.toString();
        if (text.endsWith(".")) text = text.substring(0, text.length() - 1);
        return LocalTime.parse(text);
    }
}
