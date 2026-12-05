package com.noleme.flow;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.state.Codecs;
import com.noleme.flow.state.FlowFingerprint;
import com.noleme.flow.state.Storage;
import com.noleme.flow.state.store.StateStore;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The settings of a runtime created by {@link Flow#createParallel(ParallelOptions, com.noleme.flow.node.Node...)}.
 *
 * @param concurrency how many steps run at once
 * @param executor where steps run: when empty, each run creates virtual threads of its own, and closes them when it
 *                 ends. A provided executor is supplied once, by the runtime's first run, then used as is by every run,
 *                 and never shut down by the runtime.
 * @param storage as in {@link PipelineOptions}
 */
public record ParallelOptions(
    Concurrency concurrency,
    Optional<Supplier<ExecutorService>> executor,
    Optional<Storage> storage
)
{
    public ParallelOptions
    {
        Objects.requireNonNull(concurrency, "concurrency cannot be null");
        Objects.requireNonNull(executor, "executor cannot be null");
        Objects.requireNonNull(storage, "storage cannot be null");
    }

    /**
     * @return options for runs on virtual threads of their own
     */
    public static ParallelOptions of(Concurrency concurrency)
    {
        return new ParallelOptions(concurrency, Optional.empty(), Optional.empty());
    }

    /**
     * @return options for runs on the provided executor
     */
    public static ParallelOptions of(Concurrency concurrency, Supplier<ExecutorService> executor)
    {
        return new ParallelOptions(concurrency, Optional.of(Objects.requireNonNull(executor, "executor cannot be null")), Optional.empty());
    }

    /**
     * Keeps the values that have a codec off-heap, encoded, without a limit, apart from small ones, which stay on the
     * heap: see {@link Storage#Storage(Codecs)}. What a node reads back is a copy.
     *
     * @param codecs the values that go to the store
     */
    @Experimental
    public ParallelOptions withStore(Codecs codecs)
    {
        return new ParallelOptions(this.concurrency, this.executor, Optional.of(new Storage(codecs)));
    }

    /**
     * Keeps the values that have a codec in a store, encoded, instead of memory. What a node reads back is a copy.
     *
     * @param store creates each run's store
     * @param codecs the values that go to the store
     */
    @Experimental
    public ParallelOptions withStore(Function<FlowFingerprint, StateStore> store, Codecs codecs)
    {
        return new ParallelOptions(this.concurrency, this.executor, Optional.of(new Storage(store, codecs)));
    }
}
