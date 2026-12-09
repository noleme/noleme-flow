package com.noleme.flow;

import com.noleme.flow.annotation.Experimental;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * How far a timed stream has got: its watermark is the time up to which it is taken to have delivered everything. What
 * waits for a time goes on once the watermark passes it.
 *
 * @param lateness how far the watermark stays behind the highest time seen: how much out of order items may come. More
 * of it loses fewer late items, and makes what waits for the stream wait longer
 * @param idleAfter how long the stream may be quiet before others stop waiting for it, if they ever do
 */
@Experimental
public record Watermarks(Duration lateness, Optional<Duration> idleAfter)
{
    public Watermarks
    {
        Objects.requireNonNull(lateness, "lateness cannot be null");
        Objects.requireNonNull(idleAfter, "idleAfter cannot be null");
        if (lateness.isNegative())
            throw new IllegalArgumentException("lateness cannot be negative");
        if (idleAfter.filter(quiet -> !quiet.isPositive()).isPresent())
            throw new IllegalArgumentException("idleAfter must be positive");
    }

    public static Watermarks bounded(Duration lateness)
    {
        return new Watermarks(lateness, Optional.empty());
    }

    /**
     * Stops others from waiting for this stream once it has given nothing with a time for {@code quiet}, until it does
     * again. An endless stream needs it as soon as another waits for it, as a topic may stay quiet for hours; one that ends
     * doesn't.
     * <p>
     * What comes after a quiet time may be late for those that went on without it. On the serial runtime, a stream is also
     * quiet while the steps of others run, so {@code quiet} has to be longer than the longest of them.
     */
    public Watermarks idleAfter(Duration quiet)
    {
        return new Watermarks(this.lateness, Optional.of(quiet));
    }
}
