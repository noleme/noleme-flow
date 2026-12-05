package com.noleme.flow.state.store;

import com.noleme.flow.state.StateKey;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A store in a map, which fails on any call the {@link StateStore} contract rules out: a key put twice, read or removed
 * while absent, a call from another thread, or once closed.
 */
public final class MapStore implements StateStore
{
    private final Map<StateKey, byte[]> values = new HashMap<>();
    private final Thread owner = Thread.currentThread();
    private boolean closed;

    @Override
    public void put(StateKey key, byte[] value)
    {
        this.check();
        if (this.values.putIfAbsent(key, value) != null)
            throw new IllegalStateException(key + " was put twice");
    }

    @Override
    public byte[] get(StateKey key)
    {
        this.check();
        return this.present(key, this.values.get(key));
    }

    @Override
    public void remove(StateKey key)
    {
        this.check();
        this.present(key, this.values.remove(key));
    }

    @Override
    public void close()
    {
        this.check();
        this.closed = true;
    }

    public boolean isClosed()
    {
        return this.closed;
    }

    /**
     * @return the keys that were put, and not removed
     */
    public List<StateKey> keys()
    {
        return List.copyOf(this.values.keySet());
    }

    private byte[] present(StateKey key, byte[] value)
    {
        if (value == null)
            throw new IllegalStateException(key + " isn't there");
        return value;
    }

    private void check()
    {
        if (this.closed)
            throw new IllegalStateException("the store is closed");
        if (Thread.currentThread() != this.owner)
            throw new IllegalStateException("the store belongs to " + this.owner);
    }
}
