package com.noleme.flow.state;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.state.store.OffHeapStore;
import com.noleme.flow.state.store.OnHeapStore;
import com.noleme.flow.state.store.SplitStore;
import com.noleme.flow.state.store.StateStore;

import java.util.Objects;
import java.util.function.Function;

/**
 * Where a runtime's runs keep the values that leave memory, and which ones do.
 *
 * @param store creates each run's store
 * @param codecs the values that go to the store: those that have a codec. The others stay live in memory.
 */
@Experimental
public record Storage(Function<FlowFingerprint, StateStore> store, Codecs codecs)
{
    public Storage
    {
        Objects.requireNonNull(store, "store cannot be null");
        Objects.requireNonNull(codecs, "codecs cannot be null");
    }

    /**
     * Keeps values off-heap, without a limit, apart from those of 256 bytes or less once encoded: they stay on the heap,
     * where they are faster to reach, and take about as much room as what it takes to keep track of an off-heap one.
     */
    public Storage(Codecs codecs)
    {
        this(_ -> new SplitStore(256, new OnHeapStore(), new OffHeapStore()), codecs);
    }
}
