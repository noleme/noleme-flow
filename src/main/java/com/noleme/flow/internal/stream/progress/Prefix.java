package com.noleme.flow.internal.stream.progress;

import java.util.HashSet;
import java.util.Set;

/**
 * How many items of a stream are over in a row, from its first one on. They may be over in any order.
 */
public final class Prefix
{
    private long length;
    /* Those that are over, after one that isn't */
    private final Set<Long> ahead = new HashSet<>();

    /**
     * An item is over, which is told once.
     */
    public void add(long index)
    {
        if (index != this.length)
        {
            this.ahead.add(index);
            return;
        }
        do {
            this.length++;
        }
        while (this.ahead.remove(this.length));
    }

    public long length()
    {
        return this.length;
    }
}
