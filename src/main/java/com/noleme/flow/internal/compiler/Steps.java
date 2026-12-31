package com.noleme.flow.internal.compiler;

import com.noleme.flow.Endable;
import com.noleme.flow.Join;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Source;
import com.noleme.flow.Window;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.definition.Either;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.OnError;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.io.input.InputExtractor;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.BiNode;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;
import com.noleme.flow.stream.StreamJoin;
import com.noleme.flow.stream.WindowAccumulator;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/**
 * Turns a node into the step that runs its actor, and into those that tell the keys of its window.
 */
final class Steps
{
    private Steps() {}

    /**
     * @param ids gives the id of each node of the graph
     * @throws CompilationException if the node's actor is {@link Endable}: all the runs share this actor, so ending one of them
     *                              would also end the others
     */
    static Step of(Node node, NodeId id, Function<Node, NodeId> ids)
    {
        if (Names.actorOf(node).filter(Endable.class::isInstance).isPresent())
            throw new CompilationException("Node " + id + " has an actor that is Endable, but all the runs of the flow would share it: ending one of them would also end the others. Create it with open(…) instead, so that each run has its own instance");

        var step = unwrapped(node, id, ids);
        return node.getWrapper().map(wrapper -> new Wrapping(wrapper).around(step)).orElse(step);
    }

    /**
     * @return how the failures of the node's step are handled, empty if they all fail the run
     */
    static Optional<OnError> onErrorOf(Node node, Function<Node, NodeId> ids)
    {
        var branches = node.getRequiredBy().stream()
            .<OnError.Branch>mapMulti((other, all) -> {
                if (other instanceof Pipe<?, ?> pipe && pipe.getActor() instanceof Marker.Caught<?>(var type, var condition, var lookedAt))
                    all.accept(new OnError.Branch(ids.apply(pipe), type, condition.map(Steps::erase), lookedAt.map(ids)));
            })
            .toList()
        ;
        return branches.isEmpty() && node.getLetters().isEmpty() ? Optional.empty() : Optional.of(new OnError(branches, node.getLetters()));
    }

    private static Step unwrapped(Node node, NodeId id, Function<Node, NodeId> ids)
    {
        return switch (node) {
            case Recipient<?> recipient -> new Step.Collect(id, recipient.getIdentifier(), ids.apply(recipient.getSimpleUpstream()));
            case Source<?> source when source.getActor() instanceof InputExtractor<?> input -> new Step.ReadInput(id, input.getKey());
            case Source<?> source -> new Step.Extract(id, source.getActor());
            case Pipe<?, ?> pipe when pipe.getActor() instanceof Marker.Timed<?>(var time, var watermarks) -> new Step.ItemTime(id, erase(time), ids.apply(pipe.getSimpleUpstream()), watermarks);
            case Pipe<?, ?> pipe when pipe.getActor() instanceof Marker.Otherwise<?>(var fallback) -> new Step.FirstOf(id, List.of(ids.apply(pipe.getSimpleUpstream())), Optional.of(fallback));
            case Pipe<?, ?> pipe when pipe.getActor() instanceof Marker.Caught<?> -> new Step.Caught(id, ids.apply(pipe.getSimpleUpstream()));
            case Pipe<?, ?> pipe -> new Step.Transform(id, erase(pipe.getActor()), ids.apply(pipe.getSimpleUpstream()));
            case StreamJoin<?, ?, ?> join -> new Step.Match(id, erase(join.getActor()), left(join, id, ids), right(join, id, ids), span(join.getWindow()), join.getMaxParallelism());
            case Join<?, ?, ?> join when join.getLookup().isPresent() -> lookup(join, join.getLookup().get(), id, ids);
            case Join<?, ?, ?> join when join.getActor() instanceof Either<?> -> new Step.FirstOf(id, List.of(ids.apply(join.getUpstream1()), ids.apply(join.getUpstream2())), Optional.empty());
            case Join<?, ?, ?> join -> new Step.Combine(id, erase(join.getActor()), ids.apply(join.getUpstream1()), ids.apply(join.getUpstream2()));
            case Sink<?> sink -> new Step.Load(id, erase(sink.getActor()), ids.apply(sink.getSimpleUpstream()));
            case StreamGenerator<?, ?> generator -> generate(id, erase(generator), ids);
            case StreamAccumulator<?, ?> accumulator -> new Step.Accumulate(id, erase(accumulator.getActor()), ids.apply(accumulator.getSimpleUpstream()));
            case WindowAccumulator<?, ?> accumulator -> new Step.AccumulateWindow(id, erase(accumulator.getActor()), ids.apply(accumulator.getSimpleUpstream()), accumulator.getWindow().size());
        };
    }

    /**
     * Waiting for the last value of all takes a window too, which starts at the beginning of time.
     */
    private static Step lookup(Join<?, ?, ?> join, Window.Lookup lookup, NodeId id, Function<Node, NodeId> ids)
    {
        BiTransformer<Object, Object, Object> actor = erase(join.getActor());
        return switch (lookup) {
            case Window.Last<?>(_, var waits) when !waits -> new Step.CombineSoFar(id, actor, ids.apply(join.getUpstream1()), ids.apply(join.getUpstream2()));
            case Window.Last<?> _ -> new Step.CombineWithin(id, actor, left(join, id, ids), right(join, id, ids), new Step.Span(EventTime.FOREVER, Duration.ZERO), Step.Taken.LATEST);
            case Window.KeyedLast<?, ?>(var window, var waits) -> new Step.CombineWithin(id, actor, left(join, id, ids), right(join, id, ids), span(window), waits ? Step.Taken.LATEST : Step.Taken.SO_FAR);
            case Window.KeyedAll<?, ?>(var window) -> new Step.CombineWithin(id, actor, left(join, id, ids), right(join, id, ids), span(window), Step.Taken.ALL);
        };
    }

    private static Step.Side left(BiNode join, NodeId id, Function<Node, NodeId> ids)
    {
        return new Step.Side(ids.apply(join.getUpstream1()), keyOf(id, "key"));
    }

    private static Step.Side right(BiNode join, NodeId id, Function<Node, NodeId> ids)
    {
        return new Step.Side(ids.apply(join.getUpstream2()), keyOf(id, "other key"));
    }

    private static Step.Span span(Window.Keyed<?, ?> window)
    {
        return new Step.Span(window.window().before(), window.window().after());
    }

    private static NodeId keyOf(NodeId join, String side)
    {
        return new NodeId(join.uid() + "/" + side, join.name().map(name -> name + "/" + side), join.label() + "/" + side, join.tag().map(tag -> tag + "/" + side));
    }

    private static Step.Generate generate(NodeId id, StreamGenerator<Object, ?> generator, Function<Node, NodeId> ids)
    {
        Optional<NodeId> input = Optional.ofNullable(generator.getSimpleUpstream()).map(ids);
        return new Step.Generate(id, generator::produceGenerator, input, generator.getMaxParallelism(), generator.getLane().map(Steps::<Transformer<Object, Object>>erase));
    }

    /**
     * @return the steps that tell the keys of a node's window, if it has one: they have no node of their own
     */
    static List<Step.ItemKey> keysOf(Node node, Step step)
    {
        return switch (node) {
            case StreamJoin<?, ?, ?> join -> keysOf(step, join.getWindow().key(), join.getWindow().otherKey());
            case Join<?, ?, ?> join when join.getLookup().orElse(null) instanceof Window.KeyedLast<?, ?>(var window, _) -> keysOf(step, window.key(), window.otherKey());
            case Join<?, ?, ?> join when join.getLookup().orElse(null) instanceof Window.KeyedAll<?, ?>(var window) -> keysOf(step, window.key(), window.otherKey());
            /* Without keys, every item has the same */
            case Join<?, ?, ?> _ -> keysOf(step, _ -> true, _ -> true);
            default -> List.of();
        };
    }

    private static List<Step.ItemKey> keysOf(Step step, Transformer<?, ?> key, Transformer<?, ?> otherKey)
    {
        return switch (step) {
            case Step.Match(_, _, var left, var right, _, _) -> List.of(new Step.ItemKey(left.key(), erase(key), left.value()), new Step.ItemKey(right.key(), erase(otherKey), right.value()));
            case Step.CombineWithin(_, _, var input, var read, _, _) -> List.of(new Step.ItemKey(input.key(), erase(key), input.value()), new Step.ItemKey(read.key(), erase(otherKey), read.value()));
            default -> List.of();
        };
    }

    /**
     * @return the keys the step waits for: those of both sides for a join with a window, unless it takes what is there
     */
    static List<NodeId> requiredKeysOf(Step step)
    {
        return switch (step) {
            case Step.Match(_, _, var left, var right, _, _) -> List.of(left.key(), right.key());
            case Step.CombineWithin(_, _, var input, var read, _, var taken) -> taken.waits() ? List.of(input.key(), read.key()) : List.of(input.key());
            default -> List.of();
        };
    }

    @SuppressWarnings("unchecked")
    static <T> T erase(Object value)
    {
        return (T) value;
    }
}
