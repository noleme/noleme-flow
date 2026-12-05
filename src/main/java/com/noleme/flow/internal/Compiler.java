package com.noleme.flow.internal;

import com.noleme.flow.Join;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Source;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.io.input.InputExtractor;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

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
     *                              joining or waiting for a node that runs neither in the same item, nor in an item that
     *                              contains it, nor once per run, or relating what aren't two streams started once per
     *                              run through {@code until(…)} or {@code Latest}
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

        List<NodeId> order = discovered.stream().map(ids::get).toList();
        Map<NodeId, Step> steps = new HashMap<>();
        Map<NodeId, List<NodeId>> requirements = new HashMap<>();
        Map<NodeId, List<NodeId>> dependents = new HashMap<>();
        Map<NodeId, Integer> consumers = new HashMap<>();
        for (Node node : discovered)
        {
            NodeId id = ids.get(node);
            steps.put(id, toStep(node, id, ids::get));
            requirements.put(id, node.getRequirements().stream().map(ids::get).distinct().toList());
            dependents.put(id, node.getRequiredBy().stream().map(ids::get).distinct().toList());
        }
        for (Step step : steps.values())
        {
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

        Map<NodeId, List<Requirement>> classified = new HashMap<>();
        for (NodeId id : order)
        {
            classified.put(id, requirements.get(id).stream()
                .map(required -> classify(steps.get(id), required, scopes, describe))
                .toList()
            );
        }

        Map<NodeId, NodeId> stops = new HashMap<>();
        for (Node node : discovered)
        {
            if (node instanceof StreamGenerator<?, ?> generator)
                generator.getSignals().forEach(signal -> stops.put(ids.get(signal), ids.get(generator)));
        }
        List<Relation> relations = relations(order, steps, stops, scopes, describe);
        Map<NodeId, List<NodeId>> serves = sideOnly(relations, order, steps, dependents, stops, scopes, describe);

        var units = level(List.of(), steps.keySet(), steps, requirements, scopes, grouped(relations, rank), rank);
        return new CompiledFlow(steps, units, classified, dependents, generators, enclosing, consumers, stops, serves);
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
            case Pipe<?, ?> pipe -> new Step.Transform(id, erase(pipe.getActor()), ids.apply(pipe.getSimpleUpstream()));
            case Join<?, ?, ?> join when join.joinsLatest() -> new Step.CombineLatest(id, erase(join.getActor()), ids.apply(join.getUpstream1()), ids.apply(join.getUpstream2()));
            case Join<?, ?, ?> join -> new Step.Combine(id, erase(join.getActor()), ids.apply(join.getUpstream1()), ids.apply(join.getUpstream2()));
            case Sink<?> sink -> new Step.Load(id, erase(sink.getActor()), ids.apply(sink.getSimpleUpstream()));
            case StreamGenerator<?, ?> generator -> generate(id, erase(generator), ids);
            case StreamAccumulator<?, ?> accumulator -> new Step.Accumulate(id, erase(accumulator.getActor()), ids.apply(accumulator.getSimpleUpstream()));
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
     * join runs in the inner of its inputs' scopes, and any other step runs where its input does.
     */
    private static Map<NodeId, List<NodeId>> scopes(List<NodeId> order, Map<NodeId, Step> steps, Function<NodeId, String> describe)
    {
        Map<NodeId, List<NodeId>> scopes = new HashMap<>();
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
            case Step.CombineLatest(_, _, var input, _) -> scopes.get(input);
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
     * step of another stream through that stream's accumulator.
     *
     * @throws CompilationException if the required step runs in a stream that doesn't enclose the waiting step
     */
    private static Requirement classify(Step step, NodeId required, Map<NodeId, List<NodeId>> scopes, Function<NodeId, String> describe)
    {
        List<NodeId> waitsIn = scopes.get(step.id());
        /* A generator waits outside of its own stream */
        if (step instanceof Step.Generate)
            waitsIn = waitsIn.subList(0, waitsIn.size() - 1);
        List<NodeId> runsIn = scopes.get(required);

        if (runsIn.equals(waitsIn))
            return new Requirement.SameScope(required);
        if (startsWith(waitsIn, runsIn))
            return new Requirement.Enclosing(required, runsIn.isEmpty() ? Optional.empty() : Optional.of(runsIn.getLast()));
        if (step instanceof Step.Accumulate(_, _, var input) && input.equals(required))
            return new Requirement.StreamClosed(required, runsIn.getLast());
        throw new CompilationException("Node " + describe.apply(step.id()) + " waits for " + describe.apply(required) + ", which runs once per item of a stream that doesn't enclose it: wait for that stream's accumulator instead");
    }

    /**
     * One stream makes use of another's values without waiting for them.
     *
     * @param source the generator of the stream whose values are used
     * @param served the generator of the stream that reads them, or that they end
     */
    private record Relation(NodeId source, NodeId served) {}

    /**
     * @throws CompilationException if a relation isn't between two streams of the root scope, or reads the latest value
     *                              of its own stream
     */
    private static List<Relation> relations(
        List<NodeId> order,
        Map<NodeId, Step> steps,
        Map<NodeId, NodeId> stops,
        Map<NodeId, List<NodeId>> scopes,
        Function<NodeId, String> describe
    )
    {
        List<Relation> relations = new ArrayList<>();
        for (NodeId id : order)
        {
            if (steps.get(id) instanceof Step.CombineLatest(_, _, var input, var latest))
            {
                String relation = "Node " + describe.apply(id) + " joins " + describe.apply(input) + " with the latest value of " + describe.apply(latest);
                var related = new Relation(rootStream(latest, relation, scopes, describe), rootStream(input, relation, scopes, describe));
                if (related.source().equals(related.served()))
                    throw new CompilationException(relation + ", which runs in the same stream: join it directly");
                relations.add(related);
            }
            if (stops.containsKey(id))
            {
                /* The step that matches the signal's values is the library's: the message names the signal */
                NodeId signal = steps.get(id).inputs().getFirst();
                String relation = "Stream " + describe.apply(stops.get(id)) + " ends on a value of " + describe.apply(signal);
                relations.add(new Relation(rootStream(signal, relation, scopes, describe), rootStream(stops.get(id), relation, scopes, describe)));
            }
        }
        return relations;
    }

    private static NodeId rootStream(NodeId step, String relation, Map<NodeId, List<NodeId>> scopes, Function<NodeId, String> describe)
    {
        List<NodeId> scope = scopes.get(step);
        if (scope.isEmpty())
            throw new CompilationException(relation + ", but " + describe.apply(step) + " doesn't run in a stream");
        if (scope.size() > 1)
            throw new CompilationException(relation + ", but " + describe.apply(step) + " runs in a stream started from the items of another: only streams started once per run can be related");
        return scope.getFirst();
    }

    /**
     * The streams that exist only for others: each of their steps that nothing takes or waits for is read as a latest
     * value, or ends a stream, and not only their own.
     *
     * @return for each one's generator, those of the streams it serves
     * @throws CompilationException if some of them only serve each other: each would end after the other
     */
    private static Map<NodeId, List<NodeId>> sideOnly(
        List<Relation> relations,
        List<NodeId> order,
        Map<NodeId, Step> steps,
        Map<NodeId, List<NodeId>> dependents,
        Map<NodeId, NodeId> stops,
        Map<NodeId, List<NodeId>> scopes,
        Function<NodeId, String> describe
    )
    {
        Set<NodeId> read = new HashSet<>(stops.keySet());
        Map<NodeId, List<NodeId>> serves = new HashMap<>();
        for (NodeId id : order)
        {
            if (steps.get(id) instanceof Step.CombineLatest(_, _, _, var latest))
                read.add(latest);
        }
        for (Relation relation : relations)
        {
            var others = serves.computeIfAbsent(relation.source(), _ -> new ArrayList<>());
            if (!relation.served().equals(relation.source()) && !others.contains(relation.served()))
                others.add(relation.served());
        }
        serves.values().removeIf(List::isEmpty);
        for (NodeId id : order)
        {
            List<NodeId> scope = scopes.get(id);
            if (scope.isEmpty())
                continue;
            boolean ends = dependents.get(id).isEmpty() && !read.contains(id);
            boolean leaves = dependents.get(id).stream().anyMatch(dependent -> !startsWith(scopes.get(dependent), scope.subList(0, 1)));
            if (ends || leaves)
                serves.remove(scope.getFirst());
        }

        Set<NodeId> endless = new HashSet<>(serves.keySet());
        while (endless.removeIf(stream -> serves.get(stream).stream().noneMatch(endless::contains))) {}
        if (!endless.isEmpty())
            throw new CompilationException("None of the streams " + order.stream().filter(endless::contains).map(describe).toList() + " would end: each only serves another of them, through until(…) or Latest. Give one of them a step of its own, such as a sink");
        return serves;
    }

    /**
     * @return for each related stream's generator, the one that stands for its group: the earliest discovered among the
     *         streams it is related to, directly or not
     */
    private static Map<NodeId, NodeId> grouped(List<Relation> relations, Map<NodeId, Integer> rank)
    {
        Map<NodeId, NodeId> groups = new HashMap<>();
        for (Relation relation : relations)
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
            if (steps.get(element) instanceof Step.Generate)
            {
                Map<NodeId, List<NodeId>> streams = groups.get(element).stream()
                    .collect(Collectors.groupingBy(member -> elementOf(member, scope, scopes)))
                ;
                List<Unit.Segment> segments = streams.keySet().stream()
                    .sorted(Comparator.comparing(rank::get))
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
    private static List<NodeId> sort(Map<NodeId, Set<NodeId>> requirements, Map<NodeId, Integer> rank)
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
