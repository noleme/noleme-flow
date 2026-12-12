package com.noleme.flow;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.state.Codecs;
import com.noleme.flow.state.FlowFingerprint;
import com.noleme.flow.state.Storage;
import com.noleme.flow.state.store.StateStore;

import java.time.InstantSource;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * The settings of a runtime created by {@link Flow#createPipeline(PipelineOptions, com.noleme.flow.node.Node...)}.
 *
 * @param storage where runs keep the values that leave memory: when empty, none does
 * @param clock tells runs for how long a stream has been quiet: see {@link Watermarks#idleAfter}
 */
public record PipelineOptions(Optional<Storage> storage, InstantSource clock)
{
    public PipelineOptions
    {
        Objects.requireNonNull(storage, "storage cannot be null");
        Objects.requireNonNull(clock, "clock cannot be null");
    }

    public PipelineOptions()
    {
        this(Optional.empty(), InstantSource.system());
    }

    /**
     * Keeps the values that have a codec off-heap, encoded, without a limit, apart from small ones, which stay on the
     * heap: see {@link Storage#Storage(Codecs)}. What a node reads back is a copy.
     *
     * @param codecs the values that go to the store
     */
    @Experimental
    public PipelineOptions withStore(Codecs codecs)
    {
        return new PipelineOptions(Optional.of(new Storage(codecs)), this.clock);
    }

    /**
     * Keeps the values that have a codec in a store, encoded, instead of memory. What a node reads back is a copy.
     *
     * @param store creates each run's store
     * @param codecs the values that go to the store
     */
    @Experimental
    public PipelineOptions withStore(Function<FlowFingerprint, StateStore> store, Codecs codecs)
    {
        return new PipelineOptions(Optional.of(new Storage(store, codecs)), this.clock);
    }

    /**
     * Tells how long a stream has been quiet from another clock than the system's: a test moves its own forward, rather than
     * wait for {@link Watermarks#idleAfter}.
     */
    @Experimental
    public PipelineOptions withClock(InstantSource clock)
    {
        return new PipelineOptions(this.storage, clock);
    }
}
