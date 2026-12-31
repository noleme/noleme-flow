package com.noleme.flow.internal.compiler;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Orders the steps of a flow: a segment per stream, one level per scope, and a group for related streams.
 */
final class Order
{
    private final StepGraph graph;
    private final Scopes scopes;
    /* For each stream related to others, the generator that stands for its group */
    private final Map<NodeId, NodeId> groups;

    private Order(StepGraph graph, Scopes scopes, Map<NodeId, NodeId> groups)
    {
        this.graph = graph;
        this.scopes = scopes;
        this.groups = groups;
    }

    /**
     * @param groups for each stream related to others, the generator that stands for its group
     * @throws CompilationException if some steps wait on each other
     */
    static List<Unit> of(StepGraph graph, Scopes scopes, Map<NodeId, NodeId> groups)
    {
        /* Two streams can wait for each other, which no level sees: an error branch may depend on a node that was made after its step */
        sort(graph.requirements(), graph.rank());
        return new Order(graph, scopes, groups).level(List.of(), graph.steps().keySet());
    }

    /**
     * Sorts what runs in one scope: its own steps, and the segments of the streams started in it. A segment is one unit
     * whose requirements are its members' requirements in this scope, so that everything a stream needs here comes
     * before it, and everything that needs it comes after. Within a segment, the same happens one level down. Related
     * streams are one unit together.
     *
     * @param scope the scope, as the generators that enclose it
     * @param members the steps that run in that scope or deeper, apart from the scope's own generator
     */
    private List<Unit> level(List<NodeId> scope, Collection<NodeId> members)
    {
        Map<NodeId, List<NodeId>> units = new HashMap<>();
        for (NodeId member : members)
            units.computeIfAbsent(this.unitOf(member, scope), _ -> new ArrayList<>()).add(member);

        Map<NodeId, Set<NodeId>> requirements = new HashMap<>();
        units.forEach((unit, steps) -> requirements.put(unit, this.requirementsOf(unit, steps, scope)));
        return sort(requirements, this.graph.rank()).stream()
            .map(unit -> this.graph.step(unit).startsStream() ? this.streams(units.get(unit), scope) : new Unit.Single(unit))
            .toList()
        ;
    }

    /**
     * @return what stands for the step's unit in the scope: the step, its stream, or its stream's group
     */
    private NodeId unitOf(NodeId step, List<NodeId> scope)
    {
        NodeId element = this.scopes.elementOf(step, scope);
        return this.groups.getOrDefault(element, element);
    }

    /**
     * @return the other units of the scope that the unit comes after
     */
    private Set<NodeId> requirementsOf(NodeId unit, List<NodeId> steps, List<NodeId> scope)
    {
        Set<NodeId> required = new HashSet<>();
        for (NodeId step : steps)
        {
            for (NodeId requirement : this.graph.requirements().get(step))
            {
                /* What runs in an enclosing scope, the stream's own generator included, is done before this scope runs */
                if (Scopes.startsWith(this.scopes.of(requirement), scope) && (scope.isEmpty() || !requirement.equals(scope.getLast())))
                    required.add(this.unitOf(requirement, scope));
            }
        }
        required.remove(unit);
        return required;
    }

    /**
     * @param members the steps of a stream, or of related ones, their generators included
     */
    private Unit streams(List<NodeId> members, List<NodeId> scope)
    {
        Map<NodeId, List<NodeId>> streams = members.stream()
            .collect(Collectors.groupingBy(member -> this.scopes.elementOf(member, scope)))
        ;
        Map<NodeId, List<NodeId>> madeFrom = new HashMap<>();
        for (NodeId stream : streams.keySet())
        {
            madeFrom.put(stream, this.graph.step(stream) instanceof Step.Generate
                ? List.of()
                : this.graph.step(stream).inputs().stream().map(input -> this.scopes.elementOf(input, scope)).toList()
            );
        }
        List<Unit.Segment> segments = sort(madeFrom, this.graph.rank()).stream()
            .map(generator -> {
                var inner = streams.get(generator).stream()
                    .filter(member -> !member.equals(generator))
                    .toList()
                ;
                return new Unit.Segment(generator, this.level(Scopes.append(scope, generator), inner));
            })
            .toList()
        ;
        return segments.size() == 1 ? segments.getFirst() : new Unit.Group(segments);
    }

    /**
     * Kahn's algorithm. Among the elements that are ready, the earliest discovered goes first.
     *
     * @throws CompilationException if some elements wait on each other
     */
    static List<NodeId> sort(Map<NodeId, ? extends Collection<NodeId>> requirements, Map<NodeId, Integer> rank)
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
}
