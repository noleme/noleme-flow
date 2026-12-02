package com.noleme.flow.internal;

import com.noleme.flow.Join;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Source;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.io.input.InputExtractor;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Node;
import com.noleme.flow.node.SimpleNode;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;
import com.noleme.flow.stream.StreamJoin;
import com.noleme.flow.stream.StreamNode;
import com.noleme.flow.stream.StreamPipe;
import com.noleme.flow.stream.StreamSink;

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
     * @throws CompilationException if the graph has a requirement cycle, a node no runtime can execute, or a node that
     *                              waits for a stream node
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

        Map<NodeId, Step> steps = new HashMap<>();
        Map<NodeId, List<NodeId>> requirements = new HashMap<>();
        Map<NodeId, List<NodeId>> dependents = new HashMap<>();
        Map<NodeId, NodeId> generators = new HashMap<>();
        Map<NodeId, Integer> consumers = new HashMap<>();

        for (Node node : discovered)
        {
            NodeId id = ids.get(node);
            steps.put(id, toStep(node, id, ids::get));
            requirements.put(id, node.getRequirements().stream().map(ids::get).distinct().toList());
            dependents.put(id, node.getRequiredBy().stream().map(ids::get).distinct().toList());

            if (node instanceof StreamGenerator<?, ?>)
                generators.put(id, id);
            else if (node instanceof StreamNode)
                generators.put(id, ids.get(generatorOf(node)));
        }
        for (Step step : steps.values())
        {
            for (NodeId input : step.inputs())
                consumers.merge(input, 1, Integer::sum);
        }
        for (Node node : discovered)
            checkWaits(steps.get(ids.get(node)), requirements.get(ids.get(node)), generators);

        Map<NodeId, List<Requirement>> classified = new HashMap<>();
        requirements.forEach((step, required) -> classified.put(step, required.stream()
            .map(r -> classify(steps.get(step), r, generators))
            .toList()
        ));

        return new CompiledFlow(steps, order(steps, requirements, generators, rank), classified, dependents, generators, consumers);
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
            case StreamPipe<?, ?> pipe -> new Step.Transform(id, erase(pipe.getActor()), ids.apply(pipe.getSimpleUpstream()));
            case Join<?, ?, ?> join -> new Step.Combine(id, erase(join.getActor()), ids.apply(join.getUpstream1()), ids.apply(join.getUpstream2()));
            case StreamJoin<?, ?, ?> join -> new Step.Combine(id, erase(join.getActor()), ids.apply(join.getUpstream1()), ids.apply(join.getUpstream2()));
            case Sink<?> sink -> new Step.Load(id, erase(sink.getActor()), ids.apply(sink.getSimpleUpstream()));
            case StreamSink<?> sink -> new Step.Load(id, erase(sink.getActor()), ids.apply(sink.getSimpleUpstream()));
            case StreamGenerator<?, ?> generator -> generate(id, erase(generator), ids);
            case StreamAccumulator<?, ?> accumulator -> new Step.Accumulate(id, erase(accumulator.getActor()), ids.apply(accumulator.getSimpleUpstream()));
            default -> throw new CompilationException("Node " + id + " is of a type no runtime can execute: " + node.getClass().getName());
        };
    }

    private static Step.Generate generate(NodeId id, StreamGenerator<Object, ?> generator, Function<Node, NodeId> ids)
    {
        Optional<NodeId> input = Optional.ofNullable(generator.getSimpleUpstream()).map(ids);
        return new Step.Generate(id, generator::produceGenerator, input, generator.getMaxParallelism());
    }

    /**
     * A step waits for the steps it requires without taking their values, through {@code waitFor(…)}, only if they run
     * once per run: a step that runs once per stream item can only be waited for through its stream's accumulator.
     */
    private static void checkWaits(Step step, List<NodeId> requirements, Map<NodeId, NodeId> generators)
    {
        for (NodeId required : requirements)
        {
            if (!step.inputs().contains(required) && generators.containsKey(required))
                throw new CompilationException("Node " + step.id() + " waits for " + required + ", which runs once per item of a stream: wait for that stream's accumulator instead");
        }
    }

    /**
     * Where the required step runs, seen from the step that waits: in the same scope, once in a scope enclosing the
     * waiting step's stream, or in another stream, which the waiting step can only see whole.
     */
    private static Requirement classify(Step step, NodeId required, Map<NodeId, NodeId> generators)
    {
        /* A generator waits outside of its own stream */
        Optional<NodeId> waitsIn = step instanceof Step.Generate ? Optional.empty() : Optional.ofNullable(generators.get(step.id()));
        Optional<NodeId> runsIn = Optional.ofNullable(generators.get(required));

        if (runsIn.equals(waitsIn))
            return new Requirement.SameScope(required);
        if (runsIn.isEmpty())
            return new Requirement.Enclosing(required);
        return new Requirement.StreamClosed(required, runsIn.get());
    }

    /**
     * Walks up the stream side of a stream node, a join's first upstream, until its generator.
     */
    private static StreamGenerator<?, ?> generatorOf(Node node)
    {
        Node current = node;
        while (current instanceof StreamNode)
            current = current instanceof StreamJoin<?, ?, ?> join ? join.getUpstream1() : ((SimpleNode<?>) current).getSimpleUpstream();

        if (current instanceof StreamGenerator<?, ?> generator)
            return generator;
        throw new CompilationException("No stream generator could be found upstream of stream node " + NodeId.of(node));
    }

    /**
     * Sorts the condensed graph, where a stream segment (a generator and its stream steps) is one unit whose requirements
     * are its members' requirements outside of it. Every consumer of a stream therefore comes after the whole segment.
     */
    private static List<Unit> order(Map<NodeId, Step> steps, Map<NodeId, List<NodeId>> requirements, Map<NodeId, NodeId> generators, Map<NodeId, Integer> rank)
    {
        Map<NodeId, Set<NodeId>> unitRequirements = new HashMap<>();
        Map<NodeId, List<NodeId>> members = new HashMap<>();
        for (NodeId step : steps.keySet())
        {
            NodeId unit = generators.getOrDefault(step, step);
            members.computeIfAbsent(unit, _ -> new ArrayList<>()).add(step);
            Set<NodeId> unitRequired = unitRequirements.computeIfAbsent(unit, _ -> new HashSet<>());
            for (NodeId required : requirements.get(step))
            {
                NodeId requiredUnit = generators.getOrDefault(required, required);
                if (!requiredUnit.equals(unit))
                    unitRequired.add(requiredUnit);
            }
        }

        List<Unit> order = new ArrayList<>();
        for (NodeId unit : sort(unitRequirements, rank))
        {
            if (!(steps.get(unit) instanceof Step.Generate))
            {
                order.add(new Unit.Single(unit));
                continue;
            }

            Set<NodeId> segment = new HashSet<>(members.get(unit));
            Map<NodeId, Set<NodeId>> inner = new HashMap<>();
            for (NodeId member : segment)
            {
                Set<NodeId> required = new HashSet<>(requirements.get(member));
                required.retainAll(segment);
                inner.put(member, required);
            }
            List<NodeId> sorted = sort(inner, rank);
            order.add(new Unit.Segment(unit, sorted.subList(1, sorted.size())));
        }
        return order;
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
