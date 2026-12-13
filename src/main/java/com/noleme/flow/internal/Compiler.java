package com.noleme.flow.internal;

import com.noleme.flow.Join;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Source;
import com.noleme.flow.Window;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.interruption.Interruption;
import com.noleme.flow.io.input.InputExtractor;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.BiNode;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;
import com.noleme.flow.stream.StreamJoin;
import com.noleme.flow.stream.WindowAccumulator;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Compiles a definition graph into a {@link CompiledFlow}.
 */
public final class Compiler
{
    private Compiler() {}

    /**
     * Compiles the whole graph connected to the given nodes, including nodes attached only through {@code waitFor(…)}.
     * The result is deterministic: the same graph, built the same way, always compiles to the same order.
     *
     * @throws CompilationException if the graph has a requirement cycle, or uses a node where its operation means
     *                              nothing: accumulating a node outside of any stream, collecting one inside a stream,
     *                              keeping what a node opens for longer than its item or its run,
     *                              joining or waiting for a node that runs neither in the same item, nor in an item that
     *                              contains it, nor once per run, relating what aren't two streams started once per
     *                              run through {@code until(…)} or a window, or using a window on a
     *                              stream without a time
     */
    public static CompiledFlow compile(Collection<? extends Node> nodes)
    {
        List<Node> discovered = discover(nodes);
        Map<Node, NodeId> ids = new HashMap<>();
        Map<NodeId, Integer> rank = new HashMap<>();
        for (Node node : discovered)
        {
            NodeId id = NodeId.of(node);
            ids.put(node, id);
            rank.put(id, rank.size());
        }

        List<NodeId> order = new ArrayList<>(discovered.stream().map(ids::get).toList());
        Map<NodeId, Step> steps = new HashMap<>();
        Map<NodeId, List<NodeId>> requirements = new HashMap<>();
        Map<NodeId, List<NodeId>> dependents = new HashMap<>();
        Map<NodeId, Integer> consumers = new HashMap<>();
        for (Node node : discovered)
        {
            NodeId id = ids.get(node);
            steps.put(id, toStep(node, id, ids::get));
            requirements.put(id, new ArrayList<>(node.getRequirements().stream().map(ids::get).distinct().toList()));
            dependents.put(id, new ArrayList<>(node.getRequiredBy().stream().map(ids::get).distinct().toList()));
        }
        for (Node node : discovered)
        {
            for (Step.ItemKey key : keys(node, steps.get(ids.get(node))))
            {
                order.add(key.id());
                rank.put(key.id(), rank.size());
                steps.put(key.id(), key);
                requirements.put(key.id(), List.of(key.input()));
                dependents.put(key.id(), new ArrayList<>());
                dependents.get(key.input()).add(key.id());
            }
            for (NodeId key : requiredKeys(steps.get(ids.get(node))))
            {
                requirements.get(ids.get(node)).add(key);
                dependents.get(key).add(ids.get(node));
            }
        }
        for (Step step : steps.values())
        {
            if (step instanceof Step.Match)
                continue;
            for (NodeId input : step.inputs())
                consumers.merge(input, 1, Integer::sum);
        }

        Function<NodeId, String> describe = id -> Origins.describe(id, discovered);
        Map<NodeId, List<NodeId>> scopes = scopes(order, steps, describe);
        Map<NodeId, NodeId> generators = new HashMap<>();
        Map<NodeId, NodeId> enclosing = new HashMap<>();
        scopes.forEach((id, scope) -> {
            if (!scope.isEmpty())
                generators.put(id, scope.getLast());
            if (steps.get(id) instanceof Step.Generate && scope.size() > 1)
                enclosing.put(id, scope.get(scope.size() - 2));
        });

        order.forEach(id -> requireClosable(steps.get(id), steps, describe));

        Map<NodeId, NodeId> times = times(steps, scopes, describe);
        Set<NodeId> timed = timed(steps, scopes);
        Map<NodeId, NodeId> stops = new HashMap<>();
        for (Node node : discovered)
        {
            if (node instanceof StreamGenerator<?, ?> generator)
                generator.getSignals().forEach(signal -> stops.put(ids.get(signal), ids.get(generator)));
        }
        List<Relation> relations = relations(order, steps, requirements, stops, scopes, timed, describe);

        Map<NodeId, List<Requirement>> classified = new HashMap<>();
        for (NodeId id : order)
        {
            classified.put(id, requirements.get(id).stream()
                .map(required -> classify(steps.get(id), required, scopes, timed, describe))
                .toList()
            );
            for (Requirement requirement : classified.get(id))
            {
                if (requirement instanceof Requirement.Passed(_, var generator, _))
                    relations.add(new Relation(generator, scopes.get(id).getFirst(), false));
            }
        }

        Map<NodeId, List<NodeId>> sources = sources(order, steps, scopes);
        Map<NodeId, List<NodeId>> users = users(relations, sources, order, steps, dependents, stops, scopes, rank, describe);

        var units = level(List.of(), steps.keySet(), steps, requirements, scopes, grouped(relations, sources, rank), rank);
        return new CompiledFlow(steps, units, classified, dependents, generators, enclosing, consumers, stops, users, times);
    }

    /**
     * Visits each node of the connected graph once, in an order that only depends on how the graph was built.
     */
    private static List<Node> discover(Collection<? extends Node> nodes)
    {
        List<Node> discovered = new ArrayList<>();
        Set<Node> seen = new HashSet<>();
        Deque<Node> queue = new ArrayDeque<>(nodes);

        while (!queue.isEmpty())
        {
            Node node = queue.poll();
            if (!seen.add(node))
                continue;

            discovered.add(node);
            queue.addAll(node.getRequirements());
            queue.addAll(node.getRequiredBy());
            queue.addAll(node.getDownstream());
            queue.addAll(node.getRelated());
        }

        return discovered;
    }

    private static Step toStep(Node node, NodeId id, Function<Node, NodeId> ids)
    {
        return switch (node) {
            case Recipient<?> recipient -> new Step.Collect(id, recipient.getIdentifier(), ids.apply(recipient.getSimpleUpstream()));
            case Source<?> source when source.getActor() instanceof InputExtractor<?> input -> new Step.ReadInput(id, input.getKey());
            case Source<?> source -> new Step.Extract(id, source.getActor());
            case Pipe<?, ?> pipe when pipe.getActor() instanceof Marker.Timed<?>(var time, var watermarks) -> new Step.ItemTime(id, erase(time), ids.apply(pipe.getSimpleUpstream()), watermarks);
            case Pipe<?, ?> pipe -> new Step.Transform(id, erase(pipe.getActor()), ids.apply(pipe.getSimpleUpstream()));
            case StreamJoin<?, ?, ?> join -> new Step.Match(id, erase(join.getActor()), left(join, id, ids), right(join, id, ids), span(join.getWindow()), join.getMaxParallelism());
            case Join<?, ?, ?> join when join.getLast().isPresent() -> combineLast(join, join.getLast().get(), id, ids);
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
    private static Step combineLast(Join<?, ?, ?> join, Window.LastValue last, NodeId id, Function<Node, NodeId> ids)
    {
        BiTransformer<Object, Object, Object> actor = erase(join.getActor());
        return switch (last) {
            case Window.Last<?>(_, var waits) when !waits -> new Step.CombineSoFar(id, actor, ids.apply(join.getUpstream1()), ids.apply(join.getUpstream2()));
            case Window.Last<?> _ -> new Step.CombineLatestWithin(id, actor, left(join, id, ids), right(join, id, ids), new Step.Span(EventTime.FOREVER, Duration.ZERO), true);
            case Window.KeyedLast<?, ?>(var window, var waits) -> new Step.CombineLatestWithin(id, actor, left(join, id, ids), right(join, id, ids), span(window), waits);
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
        return new NodeId(join.uid() + "/" + side, join.name().map(name -> name + "/" + side), join.label() + "/" + side);
    }

    /**
     * @return the steps that tell the keys of a node's window, if it has one: they have no node of their own
     */
    private static List<Step.ItemKey> keys(Node node, Step step)
    {
        return switch (node) {
            case StreamJoin<?, ?, ?> join -> keys(step, join.getWindow().key(), join.getWindow().otherKey());
            case Join<?, ?, ?> join when join.getLast().orElse(null) instanceof Window.KeyedLast<?, ?>(var window, _) -> keys(step, window.key(), window.otherKey());
            /* Without keys, every item has the same */
            case Join<?, ?, ?> _ -> keys(step, _ -> true, _ -> true);
            default -> List.of();
        };
    }

    private static List<Step.ItemKey> keys(Step step, Transformer<?, ?> key, Transformer<?, ?> otherKey)
    {
        return switch (step) {
            case Step.Match(_, _, var left, var right, _, _) -> List.of(new Step.ItemKey(left.key(), erase(key), left.value()), new Step.ItemKey(right.key(), erase(otherKey), right.value()));
            case Step.CombineLatestWithin(_, _, var input, var latest, _, _) -> List.of(new Step.ItemKey(input.key(), erase(key), input.value()), new Step.ItemKey(latest.key(), erase(otherKey), latest.value()));
            default -> List.of();
        };
    }

    /**
     * @return the keys the step waits for: those of both sides for a join with a window, unless it takes what is there
     */
    private static List<NodeId> requiredKeys(Step step)
    {
        return switch (step) {
            case Step.Match(_, _, var left, var right, _, _) -> List.of(left.key(), right.key());
            case Step.CombineLatestWithin(_, _, var input, var latest, _, var waits) -> waits ? List.of(input.key(), latest.key()) : List.of(input.key());
            default -> List.of();
        };
    }

    private static Step.Generate generate(NodeId id, StreamGenerator<Object, ?> generator, Function<Node, NodeId> ids)
    {
        Optional<NodeId> input = Optional.ofNullable(generator.getSimpleUpstream()).map(ids);
        return new Step.Generate(id, generator::produceGenerator, input, generator.getMaxParallelism());
    }

    /**
     * Where each step runs: the generators of the streams that enclose it, outermost first, and none for the root scope.
     * A step's scope follows from its inputs': a generator adds itself, an accumulator removes the innermost stream, a
     * join runs in the inner of its inputs' scopes, and any other step runs where its input does. A stream made from the
     * items of others is started once per run.
     *
     * @return the scopes, each step after its inputs
     */
    private static Map<NodeId, List<NodeId>> scopes(List<NodeId> order, Map<NodeId, Step> steps, Function<NodeId, String> describe)
    {
        Map<NodeId, List<NodeId>> scopes = new LinkedHashMap<>();
        Deque<NodeId> pending = new ArrayDeque<>();
        for (NodeId start : order)
        {
            pending.push(start);
            /* Inputs before the steps that take them: every node is built after its inputs, so inputs form no cycle */
            while (!pending.isEmpty())
            {
                NodeId id = pending.peek();
                if (scopes.containsKey(id))
                {
                    pending.pop();
                    continue;
                }

                Step step = steps.get(id);
                List<NodeId> unresolved = step.inputs().stream()
                    .filter(input -> !scopes.containsKey(input))
                    .toList()
                ;
                if (unresolved.isEmpty())
                    scopes.put(pending.pop(), scopeOf(step, scopes, describe));
                else
                    unresolved.forEach(pending::push);
            }
        }
        return scopes;
    }

    private static List<NodeId> scopeOf(Step step, Map<NodeId, List<NodeId>> scopes, Function<NodeId, String> describe)
    {
        return switch (step) {
            case Step.ReadInput _, Step.Extract _ -> List.of();
            case Step.Transform(_, _, var input) -> scopes.get(input);
            case Step.ItemTime(_, _, var input, _) -> scopes.get(input);
            case Step.ItemKey(_, _, var input) -> scopes.get(input);
            case Step.CombineSoFar(_, _, var input, _) -> scopes.get(input);
            case Step.CombineLatestWithin(_, _, var input, _, _, _) -> scopes.get(input.value());
            case Step.Match(var id, _, _, _, _, _) -> List.of(id);
            case Step.AccumulateWindow(var id, _, _, _) -> List.of(id);
            case Step.Load(_, _, var input) -> scopes.get(input);
            case Step.Collect(var id, var identifier, var input) -> {
                if (!scopes.get(input).isEmpty())
                    throw new CompilationException("Node " + describe.apply(id) + " collects " + describe.apply(input) + " as \"" + identifier + "\", but " + input + " runs once per item of a stream: accumulate it first");
                yield List.of();
            }
            case Step.Combine(var id, _, var left, var right) -> {
                List<NodeId> leftScope = scopes.get(left);
                List<NodeId> rightScope = scopes.get(right);
                if (startsWith(rightScope, leftScope))
                    yield rightScope;
                if (startsWith(leftScope, rightScope))
                    yield leftScope;
                throw new CompilationException("Node " + describe.apply(id) + " joins " + describe.apply(left) + " and " + describe.apply(right) + ", which run in different streams: neither encloses the other");
            }
            case Step.Generate(var id, _, var input, _) -> append(input.map(scopes::get).orElse(List.of()), id);
            case Step.Accumulate(var id, _, var input) -> {
                List<NodeId> scope = scopes.get(input);
                if (scope.isEmpty())
                    throw new CompilationException("Node " + describe.apply(id) + " accumulates " + describe.apply(input) + ", which doesn't run in a stream");
                yield scope.subList(0, scope.size() - 1);
            }
        };
    }

    /**
     * Where the required step runs, seen from the step that waits: in the same scope, once in a scope enclosing the
     * waiting step, or, for an accumulator's input, once per item of the stream it closes. A step can only wait for a
     * step of another stream through that stream's accumulator, or through the time of both.
     *
     * @throws CompilationException if the required step runs in a stream that doesn't enclose the waiting step, and one of
     *                              the two has no time
     */
    private static Requirement classify(Step step, NodeId required, Map<NodeId, List<NodeId>> scopes, Set<NodeId> timed, Function<NodeId, String> describe)
    {
        List<NodeId> runsIn = scopes.get(required);
        if (step instanceof Step.Match)
            return new Requirement.Matched(required, runsIn.getFirst());
        if (step instanceof Step.AccumulateWindow)
            return new Requirement.WindowClosed(required, runsIn.getFirst());

        List<NodeId> waitsIn = scopes.get(step.id());
        /* A generator waits outside of its own stream */
        if (step instanceof Step.Generate)
            waitsIn = waitsIn.subList(0, waitsIn.size() - 1);

        if (runsIn.equals(waitsIn))
            return new Requirement.SameScope(required);
        if (startsWith(waitsIn, runsIn))
            return new Requirement.Enclosing(required, runsIn.isEmpty() ? Optional.empty() : Optional.of(runsIn.getLast()));
        if (step instanceof Step.Accumulate(_, _, var input) && input.equals(required))
            return new Requirement.StreamClosed(required, runsIn.getLast());
        if (waitsIn.size() == 1 && runsIn.size() == 1 && timed.contains(step.id()) && timed.contains(required))
            return new Requirement.Passed(required, runsIn.getFirst(), switch (step) {
                case Step.Transform(_, Marker.Held<?>(var distance), _) -> distance;
                case Step.CombineLatestWithin combine when combine.latest().key().equals(required) -> combine.span().after();
                default -> Duration.ZERO;
            });
        throw new CompilationException("Node " + describe.apply(step.id()) + " waits for " + describe.apply(required) + ", which runs once per item of a stream that doesn't enclose it: wait for that stream's accumulator instead, or give both streams a time");
    }

    /**
     * @return for each stream that is given a time, the step that tells it
     * @throws CompilationException if what is given a time isn't a stream started once per run, or has one already
     */
    private static Map<NodeId, NodeId> times(Map<NodeId, Step> steps, Map<NodeId, List<NodeId>> scopes, Function<NodeId, String> describe)
    {
        Map<NodeId, NodeId> times = new HashMap<>();
        for (NodeId id : scopes.keySet())
        {
            if (!(steps.get(id) instanceof Step.ItemTime(_, _, var input, _)))
                continue;

            String relation = "Node " + describe.apply(id) + " gives a time to " + describe.apply(input);
            NodeId stream = rootStream(input, relation, scopes, describe);
            if (!(steps.get(stream) instanceof Step.Generate))
                throw new CompilationException(relation + ", whose stream takes its times from the streams it is made from");
            NodeId other = times.putIfAbsent(stream, id);
            if (other != null)
                throw new CompilationException(relation + ", whose stream already has one from " + describe.apply(other));
        }
        return times;
    }

    /**
     * @return the steps that know the time of the item they run for: the one that tells it, and those downstream of it,
     *         in the streams made from its own too
     */
    private static Set<NodeId> timed(Map<NodeId, Step> steps, Map<NodeId, List<NodeId>> scopes)
    {
        Set<NodeId> timed = new HashSet<>();
        scopes.forEach((id, scope) -> {
            if (scope.isEmpty())
                return;
            if (steps.get(id) instanceof Step.ItemTime || steps.get(id).inputs().stream().anyMatch(timed::contains))
                timed.add(id);
        });
        return timed;
    }

    /**
     * @return for each stream started once per run, the streams its items are made from, if they are: the one that joins
     *         first, or the one that is accumulated
     */
    private static Map<NodeId, List<NodeId>> sources(List<NodeId> order, Map<NodeId, Step> steps, Map<NodeId, List<NodeId>> scopes)
    {
        Map<NodeId, List<NodeId>> sources = new HashMap<>();
        for (NodeId id : order)
        {
            switch (steps.get(id)) {
                case Step.Generate _ when scopes.get(id).size() == 1 -> sources.put(id, List.of());
                case Step.Match _, Step.AccumulateWindow _ -> sources.put(id, steps.get(id).inputs().stream()
                    .map(input -> scopes.get(input).getFirst())
                    .toList()
                );
                default -> {}
            }
        }
        return sources;
    }

    /**
     * One stream makes use of another's values without waiting for them.
     *
     * @param source the generator of the stream whose values are used
     * @param served the generator of the stream that reads them, or that they end
     * @param isEnd whether they end it
     */
    private record Relation(NodeId source, NodeId served, boolean isEnd) {}

    /**
     * @throws CompilationException if a relation isn't between two streams of the root scope, reads its own stream, or
     *                              uses a window on a step that has no time
     */
    private static List<Relation> relations(
        List<NodeId> order,
        Map<NodeId, Step> steps,
        Map<NodeId, List<NodeId>> requirements,
        Map<NodeId, NodeId> stops,
        Map<NodeId, List<NodeId>> scopes,
        Set<NodeId> timed,
        Function<NodeId, String> describe
    )
    {
        List<Relation> relations = new ArrayList<>();
        for (NodeId id : order)
        {
            switch (steps.get(id)) {
                case Step.CombineSoFar(_, _, var input, var latest) -> {
                    String relation = "Node " + describe.apply(id) + " joins " + describe.apply(input) + " with the last value so far of " + describe.apply(latest);
                    relations.add(related(latest, input, relation, "join it directly", scopes, describe));
                }
                case Step.CombineLatestWithin(_, _, var input, var latest, _, var waits) -> {
                    String relation = "Node " + describe.apply(id) + " joins " + describe.apply(input.value()) + " with the " + (waits ? "latest value" : "last value so far") + " of " + describe.apply(latest.value());
                    relations.add(related(latest.value(), input.value(), relation, "join it directly", scopes, describe));
                    requireTimes(List.of(input.value(), latest.value()), relation, timed, describe);
                }
                case Step.Match(_, _, var left, var right, _, _) -> {
                    String relation = "Node " + describe.apply(id) + " joins " + describe.apply(left.value()) + " with a window of " + describe.apply(right.value());
                    /* The matches are made from both, which relates them */
                    related(right.value(), left.value(), relation, "join it directly", scopes, describe);
                    requireTimes(List.of(left.value(), right.value()), relation, timed, describe);
                }
                case Step.AccumulateWindow(_, _, var input, _) -> {
                    String relation = "Node " + describe.apply(id) + " accumulates " + describe.apply(input) + " by window";
                    rootStream(input, relation, scopes, describe);
                    requireTimes(List.of(input), relation, timed, describe);
                }
                case Step.Transform(_, Marker.Held<?> _, var input) -> {
                    NodeId other = requirements.get(id).getLast();
                    String relation = "Node " + describe.apply(input) + " waits for a window of " + describe.apply(other);
                    /* Its requirement gives the relation, as for a wait without a window */
                    related(other, input, relation, "wait for it directly", scopes, describe);
                    requireTimes(List.of(input, other), relation, timed, describe);
                }
                default -> {}
            }
            if (stops.containsKey(id))
            {
                /* The step that matches the signal's values is the library's: the message names the signal */
                NodeId signal = steps.get(id).inputs().getFirst();
                String relation = "Stream " + describe.apply(stops.get(id)) + " ends on a value of " + describe.apply(signal);
                relations.add(new Relation(rootStream(signal, relation, scopes, describe), rootStream(stops.get(id), relation, scopes, describe), true));
            }
        }
        return relations;
    }

    /**
     * @param instead what to do if both run in the same stream
     */
    private static Relation related(
        NodeId source,
        NodeId served,
        String relation,
        String instead,
        Map<NodeId, List<NodeId>> scopes,
        Function<NodeId, String> describe
    )
    {
        var related = new Relation(rootStream(source, relation, scopes, describe), rootStream(served, relation, scopes, describe), false);
        if (related.source().equals(related.served()))
            throw new CompilationException(relation + ", which runs in the same stream. Only different streams relate that way: for what comes of one item, " + instead);
        return related;
    }

    /**
     * What a step opens is closed with its scope: nothing that outlives it can keep it.
     */
    private static void requireClosable(Step step, Map<NodeId, Step> steps, Function<NodeId, String> describe)
    {
        List<NodeId> kept = switch (step) {
            case Step.Collect _, Step.Accumulate _, Step.AccumulateWindow _, Step.Match _ -> step.inputs();
            case Step.CombineSoFar(_, _, _, var latest) -> List.of(latest);
            case Step.CombineLatestWithin(_, _, _, var latest, _, _) -> List.of(latest.value());
            case Step.ReadInput _, Step.Extract _, Step.Transform _, Step.ItemTime _, Step.ItemKey _, Step.Combine _, Step.Load _, Step.Generate _ -> List.of();
        };
        for (NodeId id : kept)
        {
            var origin = passedOnBy(id, steps);
            if (Opening.isDoneBy(steps.get(origin)))
                throw new CompilationException("Node " + describe.apply(step.id()) + " keeps what " + describe.apply(origin) + " opens, which is closed before it can be read: read it in a node of its own first");
        }
    }

    /**
     * @return the step that the value of a step comes from, which others may only have passed on
     */
    private static NodeId passedOnBy(NodeId id, Map<NodeId, Step> steps)
    {
        return switch (steps.get(id)) {
            case Step.ItemTime(_, _, var input, _) -> passedOnBy(input, steps);
            case Step.Transform(_, Object actor, var input) when actor instanceof Marker<?> || actor instanceof Interruption<?> -> passedOnBy(input, steps);
            default -> id;
        };
    }

    private static void requireTimes(List<NodeId> related, String relation, Set<NodeId> timed, Function<NodeId, String> describe)
    {
        for (NodeId step : related)
        {
            if (!timed.contains(step))
                throw new CompilationException(relation + ", but " + describe.apply(step) + " has no time: it has to come after a timed(…) in its stream");
        }
    }

    private static NodeId rootStream(NodeId step, String relation, Map<NodeId, List<NodeId>> scopes, Function<NodeId, String> describe)
    {
        List<NodeId> scope = scopes.get(step);
        if (scope.isEmpty())
            throw new CompilationException(relation + ", but " + describe.apply(step) + " doesn't run in a stream");
        if (scope.size() > 1)
            throw new CompilationException(relation + ", but " + describe.apply(step) + " runs in a stream started from the items of another: only streams started once per run can be timed or related");
        return scope.getFirst();
    }

    /**
     * The streams without a life of their own: what each of their steps gives goes to another stream, or ends one. A stream
     * with a sink or an accumulation has one, whatever waits for that, and so does one from which such a stream goes on.
     *
     * @return for each one's generator, those of the streams that use it
     * @throws CompilationException if some of them only use each other: none would even start
     */
    private static Map<NodeId, List<NodeId>> users(
        List<Relation> relations,
        Map<NodeId, List<NodeId>> sources,
        List<NodeId> order,
        Map<NodeId, Step> steps,
        Map<NodeId, List<NodeId>> dependents,
        Map<NodeId, NodeId> stops,
        Map<NodeId, List<NodeId>> scopes,
        Map<NodeId, Integer> rank,
        Function<NodeId, String> describe
    )
    {
        Set<NodeId> read = new HashSet<>(stops.keySet());
        for (NodeId id : order)
        {
            switch (steps.get(id)) {
                case Step.CombineSoFar(_, _, _, var latest) -> read.add(latest);
                case Step.CombineLatestWithin(_, _, _, var latest, _, _) -> read.add(latest.key());
                default -> {}
            }
        }

        Set<NodeId> ownLives = new HashSet<>();
        for (NodeId id : order)
        {
            if (scopes.get(id).isEmpty())
                continue;
            boolean isLast = dependents.get(id).isEmpty() && !read.contains(id);
            boolean isAccumulated = dependents.get(id).stream().anyMatch(dependent -> scopes.get(dependent).isEmpty());
            if (steps.get(id) instanceof Step.Load || isLast || isAccumulated)
                ownLives.add(scopes.get(id).getFirst());
        }
        Map<NodeId, Set<NodeId>> users = new HashMap<>();
        sources.forEach((stream, from) -> from.forEach(source -> users.computeIfAbsent(source, _ -> new HashSet<>()).add(stream)));
        for (Relation relation : relations)
        {
            var used = users.computeIfAbsent(relation.source(), _ -> new HashSet<>());
            if (!relation.isEnd())
                used.add(relation.served());
            /* What ends a stream ends those that go on from it, even once it is over. A stream that ends itself is of no use to
               another, with what it makes or not */
            else if (!goesOnFrom(relation.source(), relation.served(), sources))
                sources.keySet().stream().filter(stream -> goesOnFrom(stream, relation.served(), sources)).forEach(used::add);
        }

        /* Each stream before those it is made from */
        for (NodeId stream : sort(sources, rank).reversed())
        {
            if (!ownLives.contains(stream) && !users.getOrDefault(stream, Set.of()).isEmpty())
                continue;
            ownLives.add(stream);
            if (!sources.get(stream).isEmpty())
                ownLives.add(sources.get(stream).getFirst());
        }
        users.keySet().removeAll(ownLives);

        Set<NodeId> useless = new HashSet<>(users.keySet());
        while (useless.removeIf(stream -> !useless.containsAll(users.get(stream)))) {}
        if (!useless.isEmpty())
            throw new CompilationException("None of the streams " + order.stream().filter(useless::contains).map(describe).toList() + " would be read: each only serves another of them, through until(…) or a window. Give one of them a step of its own, such as a sink");

        Map<NodeId, List<NodeId>> sorted = new HashMap<>();
        users.forEach((stream, all) -> sorted.put(stream, all.stream().sorted(Comparator.comparing(rank::get)).toList()));
        return sorted;
    }

    /**
     * A stream made from others goes on from the one that joins, or that is accumulated: it ends after it. The one that is
     * joined with is only read: once the first has ended, and has nothing left to match, no match can come.
     */
    private static boolean goesOnFrom(NodeId stream, NodeId other, Map<NodeId, List<NodeId>> sources)
    {
        NodeId current = stream;
        while (!current.equals(other) && !sources.get(current).isEmpty())
            current = sources.get(current).getFirst();
        return current.equals(other);
    }

    /**
     * @return for each related stream's generator, the one that stands for its group: the earliest discovered among the
     *         streams it is related to, or made from, directly or not
     */
    private static Map<NodeId, NodeId> grouped(List<Relation> relations, Map<NodeId, List<NodeId>> sources, Map<NodeId, Integer> rank)
    {
        List<Relation> links = new ArrayList<>(relations);
        sources.forEach((stream, from) -> from.forEach(source -> links.add(new Relation(source, stream, false))));

        Map<NodeId, NodeId> groups = new HashMap<>();
        for (Relation relation : links)
        {
            NodeId left = groups.computeIfAbsent(relation.source(), source -> source);
            NodeId right = groups.computeIfAbsent(relation.served(), served -> served);
            NodeId first = rank.get(left) <= rank.get(right) ? left : right;
            groups.replaceAll((_, group) -> group.equals(left) || group.equals(right) ? first : group);
        }
        return groups;
    }

    /**
     * Sorts what runs in one scope: its own steps, and the segments of the streams started in it. A segment is one unit
     * whose requirements are its members' requirements in this scope, so that everything a stream needs here comes
     * before it, and everything that needs it comes after. Within a segment, the same happens one level down. Related
     * streams are one unit together.
     *
     * @param scope the scope, as the generators that enclose it
     * @param members the steps that run in that scope or deeper, apart from the scope's own generator
     * @param related for each stream related to others, the generator that stands for its group
     */
    private static List<Unit> level(
        List<NodeId> scope,
        Collection<NodeId> members,
        Map<NodeId, Step> steps,
        Map<NodeId, List<NodeId>> requirements,
        Map<NodeId, List<NodeId>> scopes,
        Map<NodeId, NodeId> related,
        Map<NodeId, Integer> rank
    )
    {
        Function<NodeId, NodeId> unitOf = step -> {
            NodeId element = elementOf(step, scope, scopes);
            return related.getOrDefault(element, element);
        };
        Map<NodeId, List<NodeId>> groups = new HashMap<>();
        for (NodeId member : members)
            groups.computeIfAbsent(unitOf.apply(member), _ -> new ArrayList<>()).add(member);

        Map<NodeId, Set<NodeId>> unitRequirements = new HashMap<>();
        groups.forEach((element, grouped) -> {
            Set<NodeId> required = new HashSet<>();
            for (NodeId member : grouped)
            {
                for (NodeId requirement : requirements.get(member))
                {
                    /* What runs in an enclosing scope, the stream's own generator included, is done before this scope runs */
                    if (!startsWith(scopes.get(requirement), scope) || (!scope.isEmpty() && requirement.equals(scope.getLast())))
                        continue;
                    NodeId requiredElement = unitOf.apply(requirement);
                    if (!requiredElement.equals(element))
                        required.add(requiredElement);
                }
            }
            unitRequirements.put(element, required);
        });

        List<Unit> units = new ArrayList<>();
        for (NodeId element : sort(unitRequirements, rank))
        {
            if (steps.get(element).startsStream())
            {
                Map<NodeId, List<NodeId>> streams = groups.get(element).stream()
                    .collect(Collectors.groupingBy(member -> elementOf(member, scope, scopes)))
                ;
                Map<NodeId, List<NodeId>> madeFrom = new HashMap<>();
                for (NodeId stream : streams.keySet())
                {
                    madeFrom.put(stream, steps.get(stream) instanceof Step.Generate
                        ? List.of()
                        : steps.get(stream).inputs().stream().map(input -> elementOf(input, scope, scopes)).toList()
                    );
                }
                List<Unit.Segment> segments = sort(madeFrom, rank).stream()
                    .map(generator -> {
                        var inner = streams.get(generator).stream()
                            .filter(member -> !member.equals(generator))
                            .toList()
                        ;
                        return new Unit.Segment(generator, level(append(scope, generator), inner, steps, requirements, scopes, related, rank));
                    })
                    .toList()
                ;
                units.add(segments.size() == 1 ? segments.getFirst() : new Unit.Group(segments));
            }
            else
                units.add(new Unit.Single(element));
        }
        return units;
    }

    /**
     * @return what stands for the step in the given scope: itself if it runs there, otherwise the generator of the
     *         stream started in that scope that it runs in, directly or not
     */
    private static NodeId elementOf(NodeId step, List<NodeId> scope, Map<NodeId, List<NodeId>> scopes)
    {
        List<NodeId> runsIn = scopes.get(step);
        return runsIn.size() == scope.size() ? step : runsIn.get(scope.size());
    }

    private static boolean startsWith(List<NodeId> scope, List<NodeId> prefix)
    {
        return scope.size() >= prefix.size() && scope.subList(0, prefix.size()).equals(prefix);
    }

    private static List<NodeId> append(List<NodeId> scope, NodeId generator)
    {
        List<NodeId> appended = new ArrayList<>(scope);
        appended.add(generator);
        return List.copyOf(appended);
    }

    /**
     * Kahn's algorithm. Among the elements that are ready, the earliest discovered goes first.
     *
     * @throws CompilationException if some elements wait on each other
     */
    private static List<NodeId> sort(Map<NodeId, ? extends Collection<NodeId>> requirements, Map<NodeId, Integer> rank)
    {
        Map<NodeId, Integer> pending = new HashMap<>();
        Map<NodeId, List<NodeId>> dependents = new HashMap<>();
        PriorityQueue<NodeId> ready = new PriorityQueue<>(Comparator.comparing(rank::get));
        requirements.forEach((element, required) -> {
            pending.put(element, required.size());
            for (NodeId r : required)
                dependents.computeIfAbsent(r, _ -> new ArrayList<>()).add(element);
            if (required.isEmpty())
                ready.add(element);
        });

        List<NodeId> sorted = new ArrayList<>();
        while (!ready.isEmpty())
        {
            NodeId element = ready.poll();
            sorted.add(element);
            for (NodeId dependent : dependents.getOrDefault(element, List.of()))
            {
                if (pending.merge(dependent, -1, Integer::sum) == 0)
                    ready.add(dependent);
            }
        }

        if (sorted.size() < requirements.size())
            throw new CompilationException("A circular reference has been detected, the graph is not suitable for execution.");
        return sorted;
    }

    @SuppressWarnings("unchecked")
    private static <T> T erase(Object value)
    {
        return (T) value;
    }
}
