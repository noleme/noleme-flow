package com.noleme.flow.internal;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventTimeTest
{
    private static final Duration HOUR = Duration.ofHours(1);
    /* Longer than all of time: a distance that never ends */
    private static final Duration FOREVER = ChronoUnit.FOREVER.getDuration();

    @Test
    void testWindowsStartAtMultiplesOfTheirSize()
    {
        assertEquals(Instant.parse("2026-12-22T10:00:00Z"), EventTime.windowStart(Instant.parse("2026-12-22T10:00:00Z"), HOUR));
        assertEquals(Instant.parse("2026-12-22T10:00:00Z"), EventTime.windowStart(Instant.parse("2026-12-22T10:59:59.999Z"), HOUR));
        assertEquals(Instant.parse("2026-12-22T00:00:00Z"), EventTime.windowStart(Instant.parse("2026-12-22T10:59:59Z"), Duration.ofDays(1)));
        assertEquals(Instant.parse("2026-12-22T10:59:59.250Z"), EventTime.windowStart(Instant.parse("2026-12-22T10:59:59.499Z"), Duration.ofMillis(250)));
    }

    @Test
    void testWindowsBeforeTheEpoch()
    {
        assertEquals(Instant.parse("1969-12-31T23:00:00Z"), EventTime.windowStart(Instant.parse("1969-12-31T23:30:00Z"), HOUR));
        assertEquals(Instant.parse("1969-12-31T23:00:00Z"), EventTime.windowStart(Instant.parse("1969-12-31T23:00:00Z"), HOUR));
        assertEquals(Instant.EPOCH, EventTime.windowStart(Instant.EPOCH, HOUR));
    }

    /* A time that's equal to the watermark may still come */
    @Test
    void testAStreamIsPastATimeOnceItsWatermarkIsAfterIt()
    {
        var time = Instant.EPOCH;

        assertFalse(EventTime.isPast(time.plusSeconds(10), time, Duration.ofSeconds(10)));
        assertTrue(EventTime.isPast(time.plusSeconds(10).plusNanos(1), time, Duration.ofSeconds(10)));
        assertFalse(EventTime.isPast(EventTime.NONE_YET, time, Duration.ZERO));
    }

    /* Times and distances come from users: they may add up to more than there is */
    @Test
    void testNothingOverflows()
    {
        assertFalse(EventTime.isPast(Instant.EPOCH, Instant.EPOCH, FOREVER));
        assertTrue(EventTime.isPast(EventTime.COMPLETE, Instant.EPOCH, FOREVER));
        assertTrue(EventTime.areWithin(Instant.MIN, Instant.MAX, FOREVER));
        assertEquals(Instant.MIN, EventTime.minus(Instant.EPOCH, FOREVER));
        assertEquals(Instant.MAX, EventTime.plus(Instant.EPOCH, FOREVER));
    }
}
