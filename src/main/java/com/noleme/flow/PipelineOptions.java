package com.noleme.flow;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.state.Codecs;
import com.noleme.flow.state.FlowFingerprint;
import com.noleme.flow.state.Storage;
import com.noleme.flow.state.store.StateStore;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * The settings of a runtime created by {@link Flow#createPipeline(PipelineOptions, com.noleme.flow.node.Node...)}.
 *
 * @param storage where runs keep the values that leave memory: when empty, none does
 */
public record PipelineOptions(Optional<Storage> storage)
{
    public PipelineOptions
    {
        Objects.requireNonNull(storage, "storage cannot be null");
    }

    public PipelineOptions()
    {
        this(Optional.empty());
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
        return new PipelineOptions(Optional.of(new Storage(codecs)));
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
        return new PipelineOptions(Optional.of(new Storage(store, codecs)));
    }
}
