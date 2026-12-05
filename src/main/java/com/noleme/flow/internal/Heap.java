package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.state.Codec;
import com.noleme.flow.state.Storage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * The values steps produce during one run, and the generators of its streams. Owned by a single thread: the runtime's
 * loop.
 * <p>
 * It decides how long each value is held, and for whom. The values themselves are in memory, apart from those that go
 * to the run's store, if it has one. A null value always stays in memory.
 */
public final class Heap implements AutoCloseable
{
    private final Map<Slot, Entry> values = new HashMap<>();
    private final Map<Slot, Generator<?>> generators = new HashMap<>();
    /* For each step read through Latest, the slot of its latest value, which counts as one more consumer of it */
    private final Map<NodeId, Slot> latest = new HashMap<>();
    private final Optional<EncodedValues> encoded;

    private sealed interface Entry
    {
        /**
         * @return how many consumers are still to come
         */
        int remaining();

        record Live(Object value, int remaining) implements Entry {}

        /* The value is in the run's store */
        record Stored(Codec<Object> codec, int remaining) implements Entry {}
    }

    /**
     * A heap that holds every value in memory.
     */
    public Heap()
    {
        this(Optional.empty());
    }

    Heap(Optional<EncodedValues> encoded)
    {
        this.encoded = encoded;
    }

    /**
     * @return what creates the heap of each run of the flow, with a store of its own if the runtime has a storage
     */
    public static Supplier<Heap> factory(CompiledFlow flow, Optional<Storage> storage)
    {
        if (storage.isEmpty())
            return Heap::new;

        var ranks = flow.ranks();
        var fingerprint = flow.fingerprint();
        return () -> {
            try {
                var store = Objects.requireNonNull(storage.get().store().apply(fingerprint), "the options provided no store");
                return new Heap(Optional.of(new EncodedValues(store, storage.get().codecs(), ranks)));
            }
            catch (RuntimeException e) {
                throw StorageFailure.of("Creating the run's store", e);
            }
        };
    }

    /**
     * Keeps a step's value for its consumers. A value nobody consumes isn't kept.
     *
     * @throws StorageFailure if the value goes to the store, and storing it fails
     */
    public void push(Slot slot, Object value, int consumers)
    {
        if (consumers <= 0)
            return;

        Optional<Codec<Object>> codec = value != null && this.encoded.isPresent() ? this.encoded.get().put(slot, value) : Optional.empty();
        this.values.put(slot, codec.isPresent() ? new Entry.Stored(codec.get(), consumers) : new Entry.Live(value, consumers));
    }

    /**
     * Keeps a step's value for its consumers, and as the latest value of that step, until a later item of its stream
     * replaces it, or the run ends. The one it replaces goes away, unless consumers of it are still to come.
     *
     * @throws StorageFailure if the value goes to the store, and storing it fails, or if removing the one it replaces does
     */
    public void pushLatest(Slot slot, Object value, int consumers)
    {
        var previous = this.latest.get(slot.step());
        /* Items may complete out of order: this one is already outdated */
        if (previous != null && index(previous) > index(slot))
        {
            this.push(slot, value, consumers);
            return;
        }

        this.push(slot, value, consumers + 1);
        this.latest.put(slot.step(), slot);
        if (previous != null)
        {
            var entry = this.values.get(previous);
            this.keep(previous, entry, entry.remaining() - 1);
        }
    }

    /**
     * @return the latest value of a step, empty if it has produced none, or a null one
     * @throws StorageFailure if the value is in the store, and reading it back fails
     */
    public Optional<Object> latest(NodeId step)
    {
        return Optional.ofNullable(this.latest.get(step)).map(slot -> this.read(slot, this.values.get(slot)));
    }

    /**
     * Provides a step's value to one consumer running in {@code scope}: the step's value in the nearest enclosing scope.
     * A value from the consumer's own scope counts that consumption, and goes away after its last consumer. A value from
     * an enclosing scope is shared by every item, and stays.
     *
     * @throws IllegalStateException if no enclosing scope holds a value for the step, which means the runtime ran a step
     *                               before its input was available
     * @throws StorageFailure if the value is in the store, and reading it back fails
     */
    public Object consume(NodeId step, Scope scope)
    {
        for (Scope current = scope; ; current = ((Scope.Item) current).parent())
        {
            var slot = new Slot(step, current);
            var entry = this.values.get(slot);
            if (entry != null)
            {
                Object value = this.read(slot, entry);
                if (current.equals(scope))
                    this.keep(slot, entry, entry.remaining() - 1);
                return value;
            }
            if (current instanceof Scope.Root)
                throw new IllegalStateException("No value is available for " + step + " in scope " + scope);
        }
    }

    /**
     * Provides, to one consumer such as an accumulator, every value a step produced across the first {@code items} items
     * of a stream, in generation order. Each value counts that consumption, and goes away after its last consumer. Items
     * whose branch was interrupted have no value, and are left out.
     *
     * @throws StorageFailure if some values are in the store, and reading one back fails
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

            all.add(this.read(slot, entry));
            this.keep(slot, entry, entry.remaining() - 1);
        }
        return all;
    }

    /**
     * Keeps a value only for the consumers still to come, such as the accumulators that read a closed item: the
     * others won't run. A value that is already gone stays gone, and the latest value of a step stays.
     *
     * @throws StorageFailure if the value is in the store, and removing it fails
     */
    public void retain(Slot slot, int consumers)
    {
        var entry = this.values.get(slot);
        if (entry != null)
            this.keep(slot, entry, this.isLatest(slot) ? consumers + 1 : consumers);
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
     * @return whether an item still holds a value, apart from the latest value of a step: a finished run leaves none
     */
    public boolean holdsItemValues()
    {
        return this.values.keySet().stream().anyMatch(slot -> slot.scope() instanceof Scope.Item && !this.isLatest(slot));
    }

    /**
     * Closes the run's store, if it has one.
     *
     * @throws StorageFailure if closing it fails
     */
    @Override
    public void close()
    {
        this.encoded.ifPresent(EncodedValues::close);
    }

    private boolean isLatest(Slot slot)
    {
        return slot.equals(this.latest.get(slot.step()));
    }

    private static long index(Slot slot)
    {
        return ((Scope.Item) slot.scope()).index();
    }

    private Object read(Slot slot, Entry entry)
    {
        return switch (entry) {
            case Entry.Live(var value, _) -> value;
            case Entry.Stored(var codec, _) -> this.encoded.orElseThrow().get(slot, codec);
        };
    }

    /**
     * Holds a value for that many more consumers, and lets it go when there is none.
     */
    private void keep(Slot slot, Entry entry, int consumers)
    {
        if (consumers > 0)
        {
            this.values.put(slot, switch (entry) {
                case Entry.Live(var value, _) -> new Entry.Live(value, consumers);
                case Entry.Stored(var codec, _) -> new Entry.Stored(codec, consumers);
            });
            return;
        }

        this.values.remove(slot);
        if (entry instanceof Entry.Stored)
            this.encoded.orElseThrow().remove(slot);
    }
}
