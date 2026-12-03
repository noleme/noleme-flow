package com.noleme.flow.impl.pipeline.stream;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;

import java.util.Iterator;

/**
 * Yields the items of an iterable, in order.
 */
public class IterableGenerator<T> implements Generator<T>
{
    private final Iterator<T> iterator;

    public IterableGenerator(Iterable<T> iterable)
    {
        this.iterator = iterable.iterator();
    }

    @Override
    public Next<T> next()
    {
        return this.iterator.hasNext() ? Next.item(this.iterator.next()) : Next.end();
    }
}
