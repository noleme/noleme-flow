package com.noleme.flow.internal.heap;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.state.Codec;
import com.noleme.flow.state.Codecs;
import com.noleme.flow.state.StateKey;
import com.noleme.flow.state.StepId;
import com.noleme.flow.state.store.StateStore;

import java.util.ArrayDeque;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The values of one run that live in its store, encoded. The {@link Heap} knows which ones are there, with which codec,
 * and for how long.
 */
final class EncodedValues implements AutoCloseable
{
    private final StateStore store;
    private final Codecs codecs;
    private final Map<NodeId, StepId> ranks;

    /**
     * @param ranks what the store knows each step as
     */
    EncodedValues(StateStore store, Codecs codecs, Map<NodeId, StepId> ranks)
    {
        this.store = Objects.requireNonNull(store, "store cannot be null");
        this.codecs = Objects.requireNonNull(codecs, "codecs cannot be null");
        this.ranks = Objects.requireNonNull(ranks, "ranks cannot be null");
    }

    /**
     * Stores a value, if it has a codec.
     *
     * @return the codec to read it back with, or empty if the value stays in memory
     * @throws StorageFailure if the codec or the store fails
     */
    Optional<Codec<Object>> put(Slot slot, Object value)
    {
        try {
            var codec = this.codecs.find(value);
            if (codec.isPresent())
                this.store.put(this.key(slot), Objects.requireNonNull(codec.get().encode(value), "the codec returned no bytes"));
            return codec;
        }
        catch (Exception e) {
            throw StorageFailure.of("Storing the value of node " + slot.step(), e);
        }
    }

    /**
     * @throws StorageFailure if the codec or the store fails
     */
    Object get(Slot slot, Codec<Object> codec)
    {
        try {
            /* shortcut: a value that every item of a stream reads is decoded for each one, cache it if a profile shows it */
            return codec.decode(Objects.requireNonNull(this.store.get(this.key(slot)), "the store returned no bytes"));
        }
        catch (Exception e) {
            throw StorageFailure.of("Reading back the value of node " + slot.step(), e);
        }
    }

    /**
     * @throws StorageFailure if the store fails
     */
    void remove(Slot slot)
    {
        try {
            this.store.remove(this.key(slot));
        }
        catch (Exception e) {
            throw StorageFailure.of("Removing the stored value of node " + slot.step(), e);
        }
    }

    /**
     * Closes the store. An interrupt that ended the run is set aside meanwhile, since a store's last writes would fail on it.
     *
     * @throws StorageFailure if the store fails
     */
    @Override
    public void close()
    {
        boolean interrupted = Thread.interrupted();
        try {
            this.store.close();
        }
        catch (Exception e) {
            throw StorageFailure.of("Closing the run's store", e);
        }
        finally {
            if (interrupted)
                Thread.currentThread().interrupt();
        }
    }

    private StateKey key(Slot slot)
    {
        var path = new ArrayDeque<Long>();
        Scope scope = slot.scope();
        while (scope instanceof Scope.Item(var parent, _, var index))
        {
            path.addFirst(index);
            scope = parent;
        }
        return new StateKey(this.ranks.get(slot.step()), path.stream().toList());
    }
}
