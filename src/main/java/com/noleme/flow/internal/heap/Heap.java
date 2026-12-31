package com.noleme.flow.internal.heap;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.watch.Watch;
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
 * The values steps produce during one run. Owned by a single thread: the runtime's loop.
 * <p>
 * It decides how long each value is held, and for whom. The values themselves are in memory, apart from those that go
 * to the run's store, if it has one. A null value always stays in memory.
 */
public final class Heap implements AutoCloseable
{
    private final Map<Slot, Entry> values = new HashMap<>();
    /* For each step whose last value so far is read, the slot of that value, which it holds */
    private final Map<NodeId, Slot> latest = new HashMap<>();
    private final Optional<EncodedValues> encoded;
    private Watch watch = Watch.NONE;

    private sealed interface Entry
    {
        /**
         * @return how many consumers are still to come, those that hold the value included
         */
        int remaining();

        /**
         * @return how many hold the value for as long as they need, even once its item closed
         */
        int holders();

        record Live(Object value, int remaining, int holders) implements Entry {}

        /* The value is in the run's store */
        record Stored(Codec<Object> codec, int remaining, int holders) implements Entry {}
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
     * @param watch told what is kept from here on
     */
    public Heap watchedBy(Watch watch)
    {
        this.watch = watch;
        return this;
    }

    /**
     * As {@link #push}, for what a step opened: it never goes to the store.
     */
    public void pushOpened(Slot slot, Object resource, int consumers)
    {
        if (consumers <= 0)
            return;

        this.values.put(slot, new Entry.Live(resource, consumers, 0));
        this.watch.valueKept(slot.step());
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
        this.values.put(slot, codec.isPresent() ? new Entry.Stored(codec.get(), consumers, 0) : new Entry.Live(value, consumers, 0));
        this.watch.valueKept(slot.step());
    }

    /**
     * Keeps a step's value for its consumers, and as the latest value of that step, until a later item of its stream
     * replaces it, or the run ends. The one it replaces goes away, unless consumers of it are still to come.
     *
     * @return the slot that isn't the latest one any more, if there is one: it is this one if a later item came first
     * @throws StorageFailure if the value goes to the store, and storing it fails, or if removing the one it replaces does
     */
    public Optional<Slot> pushLatest(Slot slot, Object value, int consumers)
    {
        var previous = this.latest.get(slot.step());
        /* Items may complete out of order: this one is already outdated */
        if (previous != null && index(previous) > index(slot))
        {
            this.push(slot, value, consumers);
            return Optional.of(slot);
        }

        this.push(slot, value, consumers + 1);
        this.hold(slot);
        this.latest.put(slot.step(), slot);
        if (previous != null)
            this.letGo(previous);
        return Optional.ofNullable(previous);
    }

    /**
     * Makes one of a value's consumers hold it: it doesn't go away with its item, only once {@link #letGo} is called.
     */
    public void hold(Slot slot)
    {
        var entry = this.values.get(slot);
        this.keep(slot, entry, entry.remaining(), entry.holders() + 1);
    }

    /**
     * Makes something else hold a value that is held already.
     */
    public void share(Slot slot)
    {
        var entry = this.values.get(slot);
        this.keep(slot, entry, entry.remaining() + 1, entry.holders() + 1);
    }

    /**
     * Ends what one call to {@link #hold} or {@link #share} started.
     *
     * @throws StorageFailure if the value is in the store, and removing it fails
     */
    public void letGo(Slot slot)
    {
        var entry = this.values.get(slot);
        this.keep(slot, entry, entry.remaining() - 1, entry.holders() - 1);
    }

    /**
     * @return a value that something holds
     * @throws StorageFailure if the value is in the store, and reading it back fails
     */
    public Object held(Slot slot)
    {
        return this.read(slot, this.values.get(slot));
    }

    /**
     * @return the latest value of a step, empty if it has produced none, or a null one
     * @throws StorageFailure if the value is in the store, and reading it back fails
     */
    public Optional<Object> latest(NodeId step)
    {
        return Optional.ofNullable(this.latest.get(step)).map(this::held);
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
                    this.keep(slot, entry, entry.remaining() - 1, entry.holders());
                return value;
            }
            if (current instanceof Scope.Root)
                throw new IllegalStateException("No value is available for " + step + " in scope " + scope);
        }
    }

    /**
     * @return whether {@link #consume} has a value to provide: a step that was skipped has none
     */
    public boolean has(NodeId step, Scope scope)
    {
        if (this.values.containsKey(new Slot(step, scope)))
            return true;
        return scope instanceof Scope.Item(var parent, _, _) && this.has(step, parent);
    }

    /**
     * Same as {@link #consume}, for several steps at once, some of which may have been skipped.
     *
     * @return the values of the steps that weren't skipped
     */
    public Map<NodeId, Object> consumePresent(List<NodeId> steps, Scope scope)
    {
        Map<NodeId, Object> values = new HashMap<>();
        for (NodeId step : steps)
        {
            if (this.has(step, scope))
                values.put(step, this.consume(step, scope));
        }
        return values;
    }

    /**
     * Provides, to one consumer such as an accumulator, every value a step produced across some items of a stream, in
     * generation order. Each value counts that consumption, and goes away after its last consumer. Items
     * whose branch was interrupted have no value, and are left out.
     *
     * @param from the index of the first item
     * @param to the index after the last one
     * @throws StorageFailure if some values are in the store, and reading one back fails
     */
    public List<Object> consumeAll(NodeId step, NodeId generator, Scope parent, long from, long to)
    {
        List<Object> all = new ArrayList<>();
        for (long index = from; index < to; index++)
        {
            var slot = new Slot(step, new Scope.Item(parent, generator, index));
            var entry = this.values.get(slot);
            if (entry == null)
                continue;

            all.add(this.read(slot, entry));
            this.keep(slot, entry, entry.remaining() - 1, entry.holders());
        }
        return all;
    }

    /**
     * Keeps a value only for the consumers still to come, such as the accumulators that read a closed item: the
     * others won't run. A value that is already gone stays gone, and one that something holds stays.
     *
     * @return whether one of those consumers will read a value
     * @throws StorageFailure if the value is in the store, and removing it fails
     */
    public boolean retain(Slot slot, int consumers)
    {
        var entry = this.values.get(slot);
        if (entry == null)
            return false;

        this.keep(slot, entry, consumers + entry.holders(), entry.holders());
        return consumers > 0;
    }

    /**
     * @return how many values are still held, for end-of-run checks
     */
    public int size()
    {
        return this.values.size();
    }

    /**
     * @return whether a consumer of an item's value is still to come, apart from those that hold it: a finished run leaves
     *         none
     */
    public boolean holdsItemValues()
    {
        return this.values.entrySet().stream().anyMatch(value -> value.getKey().scope() instanceof Scope.Item && value.getValue().remaining() > value.getValue().holders());
    }

    /**
     * Lets go of every value held in memory, as the run failed. This takes no memory.
     */
    public void abandon()
    {
        this.values.clear();
        this.latest.clear();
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

    private static long index(Slot slot)
    {
        return ((Scope.Item) slot.scope()).index();
    }

    private Object read(Slot slot, Entry entry)
    {
        return switch (entry) {
            case Entry.Live(var value, _, _) -> value;
            case Entry.Stored(var codec, _, _) -> this.encoded.orElseThrow().get(slot, codec);
        };
    }

    /**
     * Holds a value for that many more consumers, and lets it go when there is none.
     */
    private void keep(Slot slot, Entry entry, int consumers, int holders)
    {
        if (consumers > 0)
        {
            this.values.put(slot, switch (entry) {
                case Entry.Live(var value, _, _) -> new Entry.Live(value, consumers, holders);
                case Entry.Stored(var codec, _, _) -> new Entry.Stored(codec, consumers, holders);
            });
            return;
        }

        this.values.remove(slot);
        this.watch.valueGone(slot.step());
        if (entry instanceof Entry.Stored)
            this.encoded.orElseThrow().remove(slot);
    }
}
