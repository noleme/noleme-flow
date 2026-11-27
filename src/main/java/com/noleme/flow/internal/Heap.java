package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Generator;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The values steps produce during one run, and the generators of its streams. Owned by a single thread: the runtime's
 * loop.
 */
public final class Heap
{
    private final Map<Slot, Entry> values = new HashMap<>();
    private final Map<Slot, Generator<?>> generators = new HashMap<>();

    private record Entry(Object value, int remaining) {}

    /**
     * Keeps a step's value for its consumers. A value nobody consumes isn't kept.
     */
    public void push(Slot slot, Object value, int consumers)
    {
        if (consumers > 0)
            this.values.put(slot, new Entry(value, consumers));
    }

    /**
     * Provides a step's value to one consumer running in {@code scope}: the step's value in the nearest enclosing scope.
     * A value from the consumer's own scope counts that consumption, and goes away after its last consumer. A value from
     * an enclosing scope is shared by every item, and stays.
     *
     * @throws IllegalStateException if no enclosing scope holds a value for the step, which means the runtime ran a step
     *                               before its input was available
     */
    public Object consume(NodeId step, Scope scope)
    {
        for (Scope current = scope; ; current = ((Scope.Item) current).parent())
        {
            var slot = new Slot(step, current);
            var entry = this.values.get(slot);
            if (entry != null)
            {
                if (current.equals(scope))
                {
                    if (entry.remaining() <= 1)
                        this.values.remove(slot);
                    else
                        this.values.put(slot, new Entry(entry.value(), entry.remaining() - 1));
                }
                return entry.value();
            }
            if (current instanceof Scope.Root)
                throw new IllegalStateException("No value is available for " + step + " in scope " + scope);
        }
    }

    /**
     * Provides, to one consumer such as an accumulator, every value a step produced across the first {@code items} items
     * of a stream, in generation order. Each value counts that consumption, and goes away after its last consumer. Items
     * whose branch was interrupted have no value, and are left out.
     */
    public List<Object> consumeAll(NodeId step, NodeId generator, Scope parent, long items)
    {
        List<Object> all = new ArrayList<>();
        for (long index = 0; index < items; index++)
        {
            var slot = new Slot(step, new Scope.Item(parent, generator, index));
            var entry = this.values.get(slot);
            if (entry == null)
                continue;

            all.add(entry.value());
            if (entry.remaining() <= 1)
                this.values.remove(slot);
            else
                this.values.put(slot, new Entry(entry.value(), entry.remaining() - 1));
        }
        return all;
    }

    /**
     * Drops a value whose remaining consumers won't run, such as the steps an interruption blocked.
     */
    public void discard(Slot slot)
    {
        this.values.remove(slot);
    }

    /**
     * Keeps a value only for the consumers still to come, such as the accumulators that read a closed item: the
     * others won't run. A value that is already gone stays gone.
     */
    public void retain(Slot slot, int consumers)
    {
        var entry = this.values.get(slot);
        if (entry == null)
            return;

        if (consumers > 0)
            this.values.put(slot, new Entry(entry.value(), consumers));
        else
            this.values.remove(slot);
    }

    /**
     * @return the generator created for the stream of {@code generator} within {@code parent}, if it was created
     */
    public Optional<Generator<?>> generator(NodeId generator, Scope parent)
    {
        return Optional.ofNullable(this.generators.get(new Slot(generator, parent)));
    }

    public void keepGenerator(NodeId generator, Scope parent, Generator<?> instance)
    {
        this.generators.put(new Slot(generator, parent), instance);
    }

    /**
     * Drops the generator of a stream that won't generate again, if it was created.
     */
    public void dropGenerator(NodeId generator, Scope parent)
    {
        this.generators.remove(new Slot(generator, parent));
    }

    /**
     * @return how many values are still held, for end-of-run checks
     */
    public int size()
    {
        return this.values.size();
    }

    /**
     * @return whether every value still held belongs to the root scope, which is all a finished run may leave
     */
    public boolean holdsRootValuesOnly()
    {
        return this.values.keySet().stream().allMatch(slot -> slot.scope() instanceof Scope.Root);
    }
}
