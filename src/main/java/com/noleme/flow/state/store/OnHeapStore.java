package com.noleme.flow.state.store;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.state.StateKey;

import java.util.HashMap;
import java.util.Map;

/**
 * Keeps values on the heap, as bytes. It suits small values, and values that are much smaller once encoded.
 */
@Experimental
public final class OnHeapStore implements StateStore
{
    private final Map<StateKey, byte[]> values = new HashMap<>();

    @Override
    public void put(StateKey key, byte[] value)
    {
        this.values.put(key, value);
    }

    @Override
    public byte[] get(StateKey key)
    {
        /* A codec may hand these bytes over as they are, and each reader gets a copy of its own */
        return this.values.get(key).clone();
    }

    @Override
    public void remove(StateKey key)
    {
        this.values.remove(key);
    }

    @Override
    public void close()
    {
        this.values.clear();
    }
}
