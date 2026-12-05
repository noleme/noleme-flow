package com.noleme.flow.internal;

import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.io.input.Key;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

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
            case CombineLatest(_, _, var input, _) -> List.of(input);
            case Load(_, _, var input) -> List.of(input);
            case Collect(_, _, var input) -> List.of(input);
            case Generate(_, _, var input, _) -> input.map(List::of).orElse(List.of());
            case Accumulate(_, _, var input) -> List.of(input);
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

    record Combine(NodeId id, BiTransformer<Object, Object, Object> actor, NodeId left, NodeId right) implements Step {}

    /**
     * Combines its input with the latest value of a step of another stream, if there is one. It doesn't wait for that
     * step, which is no input of its own.
     *
     * @param id the step's id
     * @param actor receives the input's value, then an {@code Optional} of the latest one
     * @param input the step whose value it consumes
     * @param latest the step whose latest value it reads
     */
    record CombineLatest(NodeId id, BiTransformer<Object, Object, Object> actor, NodeId input, NodeId latest) implements Step {}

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
     */
    record Generate(NodeId id, Function<Object, Generator<?>> supplier, Optional<NodeId> input, int maxParallelism) implements Step {}

    /**
     * Receives every item of its stream that completed the branch leading to it.
     *
     * @param id the step's id
     * @param actor the accumulator
     * @param input the stream step whose items it receives
     */
    record Accumulate(NodeId id, Accumulator<Object, Object> actor, NodeId input) implements Step {}
}
