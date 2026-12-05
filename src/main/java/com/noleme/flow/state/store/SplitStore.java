package com.noleme.flow.state.store;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.state.StateKey;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Keeps small values in one store and large ones in another, such as an {@link OnHeapStore} and an {@link OffHeapStore}.
 */
@Experimental
public final class SplitStore implements StateStore
{
    private final int cutoff;
    private final StateStore small;
    private final StateStore large;
    private final Set<StateKey> larges = new HashSet<>();

    /**
     * @param cutoff the most bytes a small value takes, once encoded
     * @param small closed with this store
     * @param large closed with this store
     */
    public SplitStore(int cutoff, StateStore small, StateStore large)
    {
        this.cutoff = cutoff;
        this.small = Objects.requireNonNull(small, "small cannot be null");
        this.large = Objects.requireNonNull(large, "large cannot be null");
    }

    @Override
    public void put(StateKey key, byte[] value) throws Exception
    {
        if (value.length <= this.cutoff)
            this.small.put(key, value);
        else {
            this.large.put(key, value);
            this.larges.add(key);
        }
    }

    @Override
    public byte[] get(StateKey key) throws Exception
    {
        return this.larges.contains(key) ? this.large.get(key) : this.small.get(key);
    }

    @Override
    public void remove(StateKey key) throws Exception
    {
        if (this.larges.remove(key))
            this.large.remove(key);
        else
            this.small.remove(key);
    }

    @Override
    public void close() throws Exception
    {
        /* Closes both, even if one fails */
        try (this.small; this.large) {
            this.larges.clear();
        }
    }
}
