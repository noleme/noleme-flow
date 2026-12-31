package com.noleme.flow.internal.model;

import com.noleme.flow.Watermarks;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.internal.definition.Folding;
import com.noleme.flow.io.input.Key;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * One executable action of a compiled flow. Whether it runs once or once per stream item is a property of its scope, not of the step.
 */
public sealed interface Step
{
    NodeId id();

    /**
     * @return the steps whose values this step consumes, in the order its actor receives them
     */
    default List<NodeId> inputs()
    {
        return switch (this) {
            case ReadInput _, Extract _ -> List.of();
            case Transform(_, _, var input) -> List.of(input);
            case Combine(_, _, var left, var right) -> List.of(left, right);
            case FirstOf(_, var candidates, _) -> candidates;
            case CombineSoFar(_, _, var input, _) -> List.of(input);
            case CombineWithin(_, _, var input, _, _, _) -> List.of(input.value());
            case Match(_, _, var left, var right, _, _) -> List.of(left.value(), right.value());
            case ItemTime(_, _, var input, _) -> List.of(input);
            case ItemKey(_, _, var input) -> List.of(input);
            case Caught(_, var from) -> List.of(from);
            case AccumulateWindow(_, _, var input, _) -> List.of(input);
            case Load(_, _, var input) -> List.of(input);
            case Collect(_, _, var input) -> List.of(input);
            case Generate(_, _, var input, _, _) -> input.map(List::of).orElse(List.of());
            case Accumulate(_, _, var input) -> List.of(input);
        };
    }

    /**
     * @return whether this step starts a stream, whose items it generates or makes from those of other streams
     */
    default boolean startsStream()
    {
        return switch (this) {
            case Generate _, Match _, AccumulateWindow _ -> true;
            case ReadInput _, Extract _, Transform _, ItemTime _, ItemKey _, Combine _, FirstOf _, CombineSoFar _, CombineWithin _, Load _, Collect _, Accumulate _, Caught _ -> false;
        };
    }

    /**
     * @return whether this step runs once what it waits for has ended, even if that was skipped: it goes on with what there is
     */
    default boolean goesOnAfterSkips()
    {
        return switch (this) {
            case FirstOf _, Accumulate _ -> true;
            case ReadInput _, Extract _, Transform _, ItemTime _, ItemKey _, Combine _, CombineSoFar _, CombineWithin _, Match _, AccumulateWindow _, Load _, Collect _, Generate _, Caught _ -> false;
        };
    }

    /**
     * Provides the value the flow's {@code Input} holds under {@code key}.
     *
     * @param id the step's id
     * @param key the input's key
     */
    record ReadInput(NodeId id, Key<?> key) implements Step {}

    record Extract(NodeId id, Extractor<?> actor) implements Step {}

    record Transform(NodeId id, Transformer<Object, Object> actor, NodeId input) implements Step {}

    /**
     * Passes its input through, and tells the time of its item.
     *
     * @param id the step's id
     * @param actor gives the time, an {@code Instant}, of the input's value
     * @param input the step whose value passes through
     * @param watermarks how far the stream has got, given the times of its items
     */
    record ItemTime(NodeId id, Transformer<Object, Object> actor, NodeId input, Watermarks watermarks) implements Step {}

    /**
     * Tells the key of its item, for a window. The compiler adds it: it has no node of its own.
     *
     * @param id the step's id
     * @param actor gives the key of the input's value
     * @param input the step whose values the window relates
     */
    record ItemKey(NodeId id, Transformer<Object, Object> actor, NodeId input) implements Step {}

    /**
     * One of the two streams that a window relates.
     *
     * @param value the step whose values are related
     * @param key the {@link ItemKey} step that tells the key of each
     */
    record Side(NodeId value, NodeId key) {}

    /**
     * How far around an item's time a window goes, on each side.
     */
    record Span(Duration before, Duration after)
    {
        /**
         * @return the span seen from the other side: if B is up to an hour after A, A is up to an hour before B
         */
        public Span reversed()
        {
            return new Span(this.after, this.before);
        }
    }

    record Combine(NodeId id, BiTransformer<Object, Object, Object> actor, NodeId left, NodeId right) implements Step {}

    /**
     * The first step of an error branch. It is never executed: if the step before it fails and this branch handles the failure, it
     * completes with the {@code DeadLetter} as its value, otherwise it is skipped.
     *
     * @param id the step's id
     * @param from the step whose failures can be handled by the branch. Its value isn't used
     */
    record Caught(NodeId id, NodeId from) implements Step {}

    /**
     * Takes the value of the first of some steps that has one. It runs once each of them has ended, and being skipped is a way to
     * end: contrary to any other step, it isn't blocked by an input that was interrupted or blocked.
     *
     * @param id the step's id
     * @param candidates the steps whose values it takes, the preferred one first
     * @param fallback gives a value if none of them has one. Without it, the step interrupts
     */
    record FirstOf(NodeId id, List<NodeId> candidates, Optional<Extractor<?>> fallback) implements Step
    {
        public FirstOf
        {
            candidates = List.copyOf(candidates);
        }
    }

    /**
     * Combines its input with the last value generated so far by a step of another stream, if there is one. It doesn't wait
     * for that step, which is no input of its own.
     *
     * @param id the step's id
     * @param actor receives the input's value, then an {@code Optional} of the latest one
     * @param input the step whose value it consumes
     * @param latest the step whose latest value it reads
     */
    record CombineSoFar(NodeId id, BiTransformer<Object, Object, Object> actor, NodeId input, NodeId latest) implements Step {}

    /**
     * Combines its input with what another stream has with the same key, and a time in the span around its own.
     *
     * @param id the step's id
     * @param actor receives the input's value, then what {@link Taken#of} gives
     * @param input what it consumes
     * @param read what it reads the values of
     * @param span where the times of those it reads are, around its own item's
     * @param taken which of them it takes
     */
    record CombineWithin(NodeId id, BiTransformer<Object, Object, Object> actor, Side input, Side read, Span span, Taken taken) implements Step {}

    /**
     * What a {@link CombineWithin} takes, of the values in its span.
     */
    enum Taken
    {
        /* The last one, once the other stream is past the span */
        LATEST,
        /* The last one of those that are there */
        SO_FAR,
        /* All of them, once the other stream is past the span */
        ALL;

        public boolean waits()
        {
            return this != SO_FAR;
        }

        /**
         * @param values those it takes, in a list that can't be modified: one at most, unless it takes all of them
         * @return what the actor receives
         */
        public Object of(List<Object> values)
        {
            return switch (this) {
                case LATEST, SO_FAR -> values.isEmpty() ? Optional.empty() : Optional.ofNullable(values.getFirst());
                case ALL -> values;
            };
        }
    }

    /**
     * Starts a stream with an item per pair of items, one from each side, that have the same key, when the time of the right
     * one is in the span around the left one's.
     *
     * @param id the step's id
     * @param actor makes the item from the two values
     * @param left the stream that joins
     * @param right the stream it joins with
     * @param span where the times of the right items are, around a left one's
     * @param maxParallelism how many of the stream's items may be in flight at once
     */
    record Match(NodeId id, BiTransformer<Object, Object, Object> actor, Side left, Side right, Span span, int maxParallelism) implements Step {}

    record Load(NodeId id, Loader<Object> actor, NodeId input) implements Step {}

    /**
     * Stores its input in the run's {@code Output} under {@code identifier}.
     *
     * @param id the step's id
     * @param identifier the name the value is collected under
     * @param input the step whose value is collected
     */
    record Collect(NodeId id, String identifier, NodeId input) implements Step {}

    /**
     * Creates a generator from its input on first activation, then produces one stream item per activation.
     *
     * @param id the step's id
     * @param supplier creates the generator from the step's input
     * @param input the step whose value the supplier receives, if any
     * @param maxParallelism how many of the stream's items may be in flight at once
     * @param lane tells the lane of an item, if those of the same one run one at a time
     */
    record Generate(NodeId id, Transformer<Object, Generator<?>> supplier, Optional<NodeId> input, int maxParallelism, Optional<Transformer<Object, Object>> lane) implements Step
    {
        public Generate(NodeId id, Transformer<Object, Generator<?>> supplier, Optional<NodeId> input, int maxParallelism)
        {
            this(id, supplier, input, maxParallelism, Optional.empty());
        }
    }

    /**
     * Receives every item of its stream that completed the branch leading to it.
     *
     * @param id the step's id
     * @param actor the accumulator, which receives them one by one if it's a {@link Folding}, and all at once otherwise
     * @param input the stream step whose items it receives
     */
    record Accumulate(NodeId id, Accumulator<Object, Object> actor, NodeId input) implements Step {}

    /**
     * Starts a stream with an item per window of its input's stream that has items.
     *
     * @param id the step's id
     * @param actor makes the item from the window's start, an {@code Instant}, and the collection of its items
     * @param input the stream step whose items it receives
     * @param size how long each window is
     */
    record AccumulateWindow(NodeId id, BiTransformer<Object, Object, Object> actor, NodeId input, Duration size) implements Step {}
}
