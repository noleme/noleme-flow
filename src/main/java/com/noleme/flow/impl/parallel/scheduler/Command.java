package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * What the parallel scheduler asks of the loop that runs it.
 */
public sealed interface Command
{
    /**
     * Not a command, as it's polled: run a slot, with its inputs read from the heap: from its item's parent scope for a generator activation.
     *
     * @param reads what it reads apart from its step's inputs, to read at once: the commands that come next may let go of it
     * @param readyAt as {@link Scheduler#at} gave it
     */
    record Dispatch(Slot slot, Reads reads, long readyAt)
    {
        public Dispatch(Slot slot, Reads reads)
        {
            this(slot, reads, 0);
        }

        public Dispatch
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(reads, "reads cannot be null");
        }
    }

    /**
     * What a slot reads in other scopes than its own and those enclosing it.
     */
    sealed interface Reads
    {
        record Nothing() implements Reads {}

        /**
         * For an accumulator, the values of a whole stream.
         *
         * @param count how many items the stream generated, which is what {@code Heap.consumeAll} reads
         */
        record Items(long count) implements Reads {}

        /**
         * For an accumulator that takes its items one by one, the values of some of them, which are over.
         *
         * @param from the index of the first item, the one after the last of the previous batch
         * @param to the index after the last one
         * @param isLast whether the stream is over, and has no more of them. Otherwise, the slot goes on with others later
         */
        record Batch(long from, long to, boolean isLast) implements Reads {}

        /**
         * For a {@link Step.CombineWithin}, the values that a window keeps for its item.
         */
        record Kept(List<Slot> values, Step.Taken taken) implements Reads
        {
            public Kept
            {
                values = List.copyOf(values);
                Objects.requireNonNull(taken, "taken cannot be null");
            }
        }

        /**
         * For a {@link Step.Match}, the two values, which the slot has held since its {@link ItemDerived}.
         */
        record Pair(Slot left, Slot right) implements Reads
        {
            public Pair
            {
                Objects.requireNonNull(left, "left cannot be null");
                Objects.requireNonNull(right, "right cannot be null");
            }
        }

        /**
         * For a {@link Step.AccumulateWindow}, when its window starts, and the values, which the slot has held since its
         * {@link ItemDerived}.
         */
        record Window(Instant start, List<Slot> values) implements Reads
        {
            public Window
            {
                Objects.requireNonNull(start, "start cannot be null");
                values = List.copyOf(values);
            }
        }
    }

    /**
     * Every slot of an item ended: its values can go, except those an accumulator still has to read.
     */
    record ItemClosed(Scope.Item scope) implements Command
    {
        public ItemClosed
        {
            Objects.requireNonNull(scope, "scope cannot be null");
        }
    }

    /**
     * An item or a stream is over, and holds something to close. It only closes itself at the {@link Event.Closed} that
     * answers.
     *
     * @param holder the item's slot, as {@link Slot#of} gives, or the slot of the stream's generator in the scope the
     *               stream runs within
     */
    record Close(Slot holder) implements Command
    {
        public Close
        {
            Objects.requireNonNull(holder, "holder cannot be null");
        }
    }

    /**
     * A stream won't generate again: its generator can go.
     */
    record StreamClosed(NodeId generator, Scope parent) implements Command
    {
        public StreamClosed
        {
            Objects.requireNonNull(generator, "generator cannot be null");
            Objects.requireNonNull(parent, "parent cannot be null");
        }
    }

    /**
     * Streams start over, together if they are related: none of their items is left, and those that aren't done never will be.
     *
     * @param streams the slot of each one's generator, in the scope the stream runs within
     * @param ended the generators that had ended before, on their own, although they are related to these
     */
    record Restarted(Set<Slot> streams, Set<NodeId> ended) implements Command
    {
        public Restarted
        {
            streams = Set.copyOf(streams);
            ended = Set.copyOf(ended);
        }
    }

    /**
     * An item will be made from those of other streams: until its first slot is dispatched, it holds the values it's made
     * from, which windows still hold. The items they come from aren't done before it is.
     */
    record ItemDerived(Scope.Item scope, List<Slot> sources) implements Command
    {
        public ItemDerived
        {
            Objects.requireNonNull(scope, "scope cannot be null");
            sources = List.copyOf(sources);
        }
    }

    /**
     * An item goes no further in this run, although it would have in another: it's never done.
     */
    record ItemAbandoned(Scope.Item scope) implements Command
    {
        public ItemAbandoned
        {
            Objects.requireNonNull(scope, "scope cannot be null");
        }
    }

    /**
     * An accumulator won't run, as some of its items go no further in this run: what the others left for it can go.
     *
     * @param reads what it would have read
     */
    record AccumulatorAbandoned(Slot slot, Reads reads) implements Command
    {
        public AccumulatorAbandoned
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(reads, "reads cannot be null");
        }
    }

    /**
     * Some windows hold a value from here on: it stays once its item closed, which isn't done.
     *
     * @param windows how many of them do, each until a {@link ValueReleased}
     */
    record ValueHeld(Slot value, int windows) implements Command
    {
        public ValueHeld
        {
            Objects.requireNonNull(value, "value cannot be null");
        }
    }

    /**
     * A window lets go of a value.
     *
     * @param isDone whether it has no more use for it. Otherwise it may have been needed, and its item is never done
     */
    record ValueReleased(Slot value, boolean isDone) implements Command
    {
        public ValueReleased
        {
            Objects.requireNonNull(value, "value cannot be null");
        }
    }
}
