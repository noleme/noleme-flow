package com.noleme.flow;

import java.util.OptionalInt;

/**
 * How many steps a parallel runtime runs at once: an explicit cap, or a strategy. A strategy is resolved each time a run
 * starts, so a run follows the processors available to it then.
 * <p>
 * Streams are bounded on top of this by their own {@code maxParallelism}.
 */
public sealed interface Concurrency permits Concurrency.Fixed, Concurrency.Strategy
{
    /**
     * @param max how many steps may run at once, at least 1
     */
    static Concurrency of(int max)
    {
        return new Fixed(max);
    }

    /**
     * At most {@code max} steps run at once.
     */
    record Fixed(int max) implements Concurrency
    {
        public Fixed
        {
            if (max < 1)
                throw new IllegalArgumentException("max must be at least 1, got " + max);
        }
    }

    enum Strategy implements Concurrency
    {
        /** No cap: every ready step runs, which suits I/O-bound actors on virtual threads. */
        UNBOUNDED,
        /** One step per available processor, which suits CPU-bound actors. */
        PROCESSORS,
        /** Half the available processors, at least 1, leaving room for the rest of the application. */
        HALF_PROCESSORS,
    }

    /**
     * @return the cap this setting means on this machine, now; empty when unbounded
     */
    default OptionalInt cap()
    {
        return switch (this) {
            case Fixed(var max) -> OptionalInt.of(max);
            case Strategy.UNBOUNDED -> OptionalInt.empty();
            case Strategy.PROCESSORS -> OptionalInt.of(Runtime.getRuntime().availableProcessors());
            case Strategy.HALF_PROCESSORS -> OptionalInt.of(Math.max(1, Runtime.getRuntime().availableProcessors() / 2));
        };
    }
}
