package com.noleme.flow;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

/**
 * The settings of a runtime created by {@link Flow#createParallel(ParallelOptions, com.noleme.flow.node.Node...)}.
 *
 * @param concurrency how many steps run at once
 * @param executor where steps run: when empty, each run creates virtual threads of its own, and closes them when it
 *                 ends. A provided executor is supplied once, by the runtime's first run, then used as is by every run,
 *                 and never shut down by the runtime.
 */
public record ParallelOptions(Concurrency concurrency, Optional<Supplier<ExecutorService>> executor)
{
    public ParallelOptions
    {
        Objects.requireNonNull(concurrency, "concurrency cannot be null");
        Objects.requireNonNull(executor, "executor cannot be null");
    }

    /**
     * @return options for runs on virtual threads of their own
     */
    public static ParallelOptions of(Concurrency concurrency)
    {
        return new ParallelOptions(concurrency, Optional.empty());
    }

    /**
     * @return options for runs on the provided executor
     */
    public static ParallelOptions of(Concurrency concurrency, Supplier<ExecutorService> executor)
    {
        return new ParallelOptions(concurrency, Optional.of(Objects.requireNonNull(executor, "executor cannot be null")));
    }
}
