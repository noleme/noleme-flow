package com.noleme.flow.state.store;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.state.StateKey;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.HashMap;
import java.util.Map;

/**
 * Keeps values in native memory, out of the garbage collector's reach, and frees each one as soon as it's removed.
 * <p>
 * The JVM's settings don't bound that memory, {@code -Xmx} included. Give the store a limit where the process has one, as
 * in a container. Each value also takes about 320 bytes of heap to keep track of, so those under 200 bytes
 * or so take less heap in an {@link OnHeapStore}: see {@link SplitStore}.
 */
@Experimental
public final class OffHeapStore implements StateStore
{
    private final Map<StateKey, Block> blocks = new HashMap<>();
    private final long maxBytes;
    private long bytes;

    /* An arena frees all it allocated at once, so each value has its own */
    private record Block(Arena arena, MemorySegment segment) {}

    /**
     * A store without a limit.
     */
    public OffHeapStore()
    {
        this(Long.MAX_VALUE);
    }

    /**
     * @param maxBytes how much this store, and so one run, can hold: a value beyond that fails the run
     */
    public OffHeapStore(long maxBytes)
    {
        if (maxBytes < 1)
            throw new IllegalArgumentException("maxBytes must be at least 1, got " + maxBytes);
        this.maxBytes = maxBytes;
    }

    @Override
    public void put(StateKey key, byte[] value)
    {
        if (value.length > this.maxBytes - this.bytes)
            throw new IllegalStateException("the off-heap store is full: it holds " + this.bytes + " of its " + this.maxBytes + " bytes, and can't take " + value.length + " more");

        var arena = Arena.ofConfined();
        var segment = arena.allocate(value.length);
        MemorySegment.copy(value, 0, segment, ValueLayout.JAVA_BYTE, 0, value.length);
        this.blocks.put(key, new Block(arena, segment));
        this.bytes += value.length;
    }

    @Override
    public byte[] get(StateKey key)
    {
        return this.blocks.get(key).segment().toArray(ValueLayout.JAVA_BYTE);
    }

    @Override
    public void remove(StateKey key)
    {
        var block = this.blocks.remove(key);
        this.bytes -= block.segment().byteSize();
        block.arena().close();
    }

    @Override
    public void close()
    {
        this.blocks.values().forEach(block -> block.arena().close());
        this.blocks.clear();
    }
}
