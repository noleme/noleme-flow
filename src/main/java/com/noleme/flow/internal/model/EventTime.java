package com.noleme.flow.internal.model;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * Arithmetic on the times of items, and on watermarks. A result too far away to be told stays at the end of time it is
 * closest to.
 */
public final class EventTime
{
    /* The watermark of a stream that has yielded nothing yet, and of one that is complete */
    public static final Instant NONE_YET = Instant.MIN;
    public static final Instant COMPLETE = Instant.MAX;
    /* The distance of a window that takes everything on one side of an item */
    public static final Duration FOREVER = ChronoUnit.FOREVER.getDuration();

    private EventTime() {}

    public static Instant plus(Instant time, Duration duration)
    {
        /* As the catch would tell, without the cost of an exception for each item */
        if (duration.equals(FOREVER))
            return Instant.MAX;
        try {
            return time.plus(duration);
        }
        catch (DateTimeException | ArithmeticException _) {
            return Instant.MAX;
        }
    }

    public static Instant minus(Instant time, Duration duration)
    {
        /* As the catch would tell, without the cost of an exception for each item */
        if (duration.equals(FOREVER))
            return Instant.MIN;
        try {
            return time.minus(duration);
        }
        catch (DateTimeException | ArithmeticException _) {
            return Instant.MIN;
        }
    }

    public static Instant max(Instant a, Instant b)
    {
        return a.isBefore(b) ? b : a;
    }

    public static Instant min(Instant a, Instant b)
    {
        return a.isBefore(b) ? a : b;
    }

    /**
     * @return whether a stream has delivered everything it has up to {@code distance} after {@code time}, that time included
     */
    public static boolean isPast(Instant watermark, Instant time, Duration distance)
    {
        return watermark.equals(COMPLETE) || watermark.isAfter(plus(time, distance));
    }

    /**
     * @return the start of the window that holds {@code time}: windows start at multiples of their size since the epoch
     */
    public static Instant windowStart(Instant time, Duration size)
    {
        /* Dividing durations goes through a BigDecimal, for each item of a window */
        if (size.getNano() == 0)
            return Instant.ofEpochSecond(Math.floorDiv(time.getEpochSecond(), size.getSeconds()) * size.getSeconds());
        var sinceEpoch = Duration.between(Instant.EPOCH, time);
        var start = size.multipliedBy(sinceEpoch.dividedBy(size));
        /* The division rounds towards the epoch, which is the window's end for a time before it */
        return Instant.EPOCH.plus(start.compareTo(sinceEpoch) > 0 ? start.minus(size) : start);
    }
}
