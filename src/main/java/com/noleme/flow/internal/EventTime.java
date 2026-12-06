package com.noleme.flow.internal;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;

/**
 * Arithmetic on the times of items, and on watermarks. A result too far away to be told stays at the end of time it is
 * closest to.
 */
final class EventTime
{
    /* The watermark of a stream that has yielded nothing yet, and of one that is complete */
    static final Instant NONE_YET = Instant.MIN;
    static final Instant COMPLETE = Instant.MAX;

    private EventTime() {}

    static Instant plus(Instant time, Duration duration)
    {
        try {
            return time.plus(duration);
        }
        catch (DateTimeException | ArithmeticException _) {
            return Instant.MAX;
        }
    }

    static Instant minus(Instant time, Duration duration)
    {
        try {
            return time.minus(duration);
        }
        catch (DateTimeException | ArithmeticException _) {
            return Instant.MIN;
        }
    }

    static Instant max(Instant a, Instant b)
    {
        return a.isBefore(b) ? b : a;
    }

    static Instant min(Instant a, Instant b)
    {
        return a.isBefore(b) ? a : b;
    }

    static boolean areWithin(Instant a, Instant b, Duration distance)
    {
        return Duration.between(a, b).abs().compareTo(distance) <= 0;
    }

    /**
     * @return whether a stream has delivered everything it has up to {@code distance} after {@code time}, that time included
     */
    static boolean isPast(Instant watermark, Instant time, Duration distance)
    {
        return watermark.equals(COMPLETE) || watermark.isAfter(plus(time, distance));
    }

    /**
     * @return the start of the window that holds {@code time}: windows start at multiples of their size since the epoch
     */
    static Instant windowStart(Instant time, Duration size)
    {
        var sinceEpoch = Duration.between(Instant.EPOCH, time);
        var start = size.multipliedBy(sinceEpoch.dividedBy(size));
        /* The division rounds towards the epoch, which is the window's end for a time before it */
        return Instant.EPOCH.plus(start.compareTo(sinceEpoch) > 0 ? start.minus(size) : start);
    }
}
