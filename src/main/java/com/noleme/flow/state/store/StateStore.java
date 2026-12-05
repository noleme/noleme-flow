package com.noleme.flow.state.store;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.state.Codec;
import com.noleme.flow.state.StateKey;

/**
 * Holds the encoded values of one run: those that have a {@link Codec}. The runtime creates one per
 * run, calls it from a single thread, and closes it when the run ends, however it ends. A failure fails the run.
 * Some values may still be there when it is closed.
 */
@Experimental
public interface StateStore extends AutoCloseable
{
    void put(StateKey key, byte[] value) throws Exception;

    /**
     * @param key a key that was put, and not removed since
     */
    byte[] get(StateKey key) throws Exception;

    void remove(StateKey key) throws Exception;
}
