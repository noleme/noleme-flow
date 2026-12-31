package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.Requirement;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedSet;

/**
 * What each slot of a run waits for, and how it ended. A slot is released once each of its requirements ended, and lost if
 * one of them ended without completing: the loss spreads to the slots that wait for it. Only an abandoned one loses those that
 * go on without it. The first slot of an error branch is lost as soon as the step before it ends, whether this step failed or
 * not. If the branch handles the failure, {@link #end} therefore has to be called for this first slot, and only then for the
 * step that failed.
 */
final class Slots
{
    private final Topology topology;
    private final Streams streams;
    private final Listener listener;
    /* Root slots, and the slots of open items: a closed item's state goes with it, so state doesn't grow with a stream */
    private final Map<Slot, State> states = new LinkedHashMap<>();
    private final Map<Slot, List<Slot>> waiters = new HashMap<>();
    private long created;
    private long ended;

    private static final State RELEASED = new State.Released();
    private static final State SKIPPED = new State.Skipped();

    Slots(Topology topology, Streams streams, Listener listener)
    {
        this.topology = topology;
        this.streams = streams;
        this.listener = listener;
    }

    /**
     * Learns what happens to slots, as it happens.
     */
    interface Listener
    {
        /**
         * Nothing a slot requires is left, apart from another stream being past its item. It's either to {@link #release} or
         * to {@link #hold}.
         */
        void isMet(Slot slot);

        /**
         * A slot won't run, as something it requires was skipped.
         *
         * @return whether it has to wait for its turn before it ends: {@link #end} is then to be called
         */
        boolean mustWaitToSkip(Slot slot);

        /**
         * A slot ended. Those that waited for it know.
         *
         * @param wasReleased whether it could run
         */
        void hasEnded(Slot slot, Ending ending, boolean wasReleased);
    }

    private sealed interface State
    {
        /* Created, and waiting for that many requirements to end, or for another stream */
        record Waiting(int unmet) implements State {}

        /* Ready, in flight, or both as soon as its item has a place */
        record Released() implements State {}

        /* It won't run, and waits for its turn to end */
        record Skipped() implements State {}

        record Ended(Ending ending) implements State {}
    }

    private enum Wait { MET, WAITS, BLOCKS, ABANDONS }

    /**
     * Creates a slot: blocked or abandoned at once if a value it takes already was, or was interrupted, met if nothing it
     * requires is left, waiting otherwise.
     */
    void create(Slot slot)
    {
        if (this.states.putIfAbsent(slot, new State.Waiting(0)) != null)
            throw new IllegalStateException("slot " + slot + " was created twice");
        this.created++;

        int unmet = 0;
        Optional<Ending> lost = Optional.empty();
        for (Requirement requirement : this.topology.requirements(slot))
        {
            switch (this.await(slot, requirement)) {
                case WAITS -> unmet++;
                case BLOCKS -> lost = Optional.of(lost.orElse(Ending.BLOCKED));
                case ABANDONS -> lost = Optional.of(Ending.ABANDONED);
                case MET -> {}
            }
        }

        if (lost.isPresent())
        {
            if (!this.isHeldBack(slot, lost.get()))
                this.end(slot, lost.get());
        }
        else if (unmet == 0)
            this.listener.isMet(slot);
        else
            this.states.put(slot, new State.Waiting(unmet));
    }

    private Wait await(Slot slot, Requirement requirement)
    {
        return switch (requirement) {
            case Requirement.SameScope(var step) -> this.await(slot, new Slot(step, this.topology.waitsIn(slot)));
            case Requirement.Enclosing(var step, var level) -> this.await(slot, new Slot(step, this.topology.waitsIn(slot).ancestor(level)));
            case Requirement.StreamClosed(_, var generator) -> this.await(slot, this.streams.get(this.topology.streamSeenFrom(this.topology.waitsIn(slot), generator)));
            /* Its item was made once this was met */
            case Requirement.Matched _, Requirement.WindowClosed _ -> Wait.MET;
            /* Looked at last, once everything else is there */
            case Requirement.Passed _ -> Wait.MET;
        };
    }

    private Wait await(Slot slot, Slot required)
    {
        /* A slot only waits for an activation when it belongs to the item that activation opened with a value */
        if (this.topology.isActivation(required))
            return Wait.MET;

        return switch (this.states.get(required)) {
            case State.Ended(var ending) -> switch (ending) {
                case COMPLETED -> Wait.MET;
                case INTERRUPTED, BLOCKED -> this.topology.goesOnWithout(slot, required) ? Wait.MET : Wait.BLOCKS;
                case ABANDONED -> Wait.ABANDONS;
            };
            case null, default -> {
                this.waiters.computeIfAbsent(required, _ -> new ArrayList<>()).add(slot);
                yield Wait.WAITS;
            }
        };
    }

    private Wait await(Slot slot, OpenStream stream)
    {
        if (stream.isClosed())
            return stream.isAbandoned() ? Wait.ABANDONS : Wait.MET;

        stream.await(slot);
        return Wait.WAITS;
    }

    /**
     * Ends a slot, then the slots its ending blocks or abandons, one at a time.
     */
    void end(Slot slot, Ending ending)
    {
        /* Once each, even if several of its inputs are lost */
        SequencedSet<Slot> lost = new LinkedHashSet<>();
        this.end(slot, ending, lost);
        var next = ending == Ending.ABANDONED ? ending : Ending.BLOCKED;
        while (!lost.isEmpty())
        {
            var waiter = lost.removeFirst();
            if (!this.isHeldBack(waiter, next))
                this.end(waiter, next, lost);
        }
    }

    /**
     * @return whether a slot that is lost waits for its turn first
     */
    private boolean isHeldBack(Slot slot, Ending ending)
    {
        boolean isHeldBack = ending == Ending.BLOCKED && this.listener.mustWaitToSkip(slot);
        if (isHeldBack)
            this.states.put(slot, SKIPPED);
        return isHeldBack;
    }

    /**
     * @return whether it won't run, and waits for its turn to {@link #end}
     */
    boolean isSkipped(Slot slot)
    {
        return this.states.get(slot) instanceof State.Skipped;
    }

    /**
     * Records a slot's ending, and lets each slot that waits for it go on, or queues it in {@code lost}.
     */
    private void end(Slot slot, Ending ending, SequencedSet<Slot> lost)
    {
        var state = this.states.get(slot);
        if (state == null)
            throw new IllegalStateException("slot " + slot + " ends " + ending + ", but was never created");
        if (state instanceof State.Ended(var previous))
        {
            /* Lost through two of its inputs */
            if (previous.isLost() && ending.isLost())
                return;
            throw new IllegalStateException("slot " + slot + " ends " + ending + ", but already ended " + previous);
        }
        this.states.put(slot, new State.Ended(ending));
        this.ended++;

        for (Slot waiter : Optional.ofNullable(this.waiters.remove(slot)).orElse(List.of()))
        {
            if (ending == Ending.COMPLETED && !this.topology.startsBranch(waiter) || ending != Ending.ABANDONED && this.topology.goesOnWithout(waiter, slot))
                this.meet(waiter);
            else if (this.states.get(waiter) instanceof State.Waiting)
                lost.add(waiter);
        }
        this.listener.hasEnded(slot, ending, state instanceof State.Released);
    }

    /**
     * A stream closed, which these slots waited for.
     */
    void streamClosed(List<Slot> waiters, boolean isAbandoned)
    {
        for (Slot waiter : waiters)
        {
            if (!isAbandoned)
                this.meet(waiter);
            else if (this.states.get(waiter) instanceof State.Waiting)
                this.end(waiter, Ending.ABANDONED);
        }
    }

    /**
     * One of the requirements of a slot is met, which changes nothing if it ended already, or if its item closed.
     */
    private void meet(Slot slot)
    {
        if (!(this.states.get(slot) instanceof State.Waiting(var unmet)))
            return;
        if (unmet == 1)
            this.listener.isMet(slot);
        else
            this.states.put(slot, new State.Waiting(unmet - 1));
    }

    /**
     * It can run.
     */
    void release(Slot slot)
    {
        this.states.put(slot, RELEASED);
    }

    /**
     * It has to wait for another stream.
     */
    void hold(Slot slot)
    {
        this.states.put(slot, new State.Waiting(1));
    }

    /**
     * Drops its state: nothing looks at it any more.
     */
    void forget(Slot slot)
    {
        this.states.remove(slot);
    }

    /**
     * @return how the slot ended, while its state is kept
     */
    Optional<Ending> ending(Slot slot)
    {
        return this.states.get(slot) instanceof State.Ended(var ending) ? Optional.of(ending) : Optional.empty();
    }

    boolean isAllEnded()
    {
        return this.created == this.ended;
    }

    /**
     * @return the slots that wait, with how many of what
     */
    List<String> waiting()
    {
        List<String> lines = new ArrayList<>();
        this.states.forEach((slot, state) -> {
            if (state instanceof State.Waiting(var unmet))
                lines.add(slot + " waits for " + unmet + " of " + this.topology.requirements(slot));
            else if (state instanceof State.Skipped)
                lines.add(slot + " waits for its turn to be skipped");
        });
        return lines;
    }

    @Override
    public String toString()
    {
        return (this.created - this.ended) + " of " + this.created + " slots never ended";
    }
}
