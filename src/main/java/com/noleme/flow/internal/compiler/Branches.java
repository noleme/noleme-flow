package com.noleme.flow.internal.compiler;

import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Tells which steps are in an error branch: those that go on from its start, and have nothing to do if it isn't taken. A join
 * goes on from the node it's called on, an accumulation from what started its stream, and a step that takes the first
 * value of several from all of them.
 */
final class Branches
{
    private final Map<NodeId, Set<NodeId>> starts = new HashMap<>();
    /* The streams made from what is in a branch of another */
    private final Set<NodeId> ofFailures = new HashSet<>();

    Branches(StepGraph graph, Scopes scopes)
    {
        for (NodeId id : scopes.steps())
        {
            Set<NodeId> from = switch (graph.step(id)) {
                case Step.Caught _ -> Set.of(id);
                case Step.FirstOf(_, var candidates, _) -> this.startsOfAll(candidates);
                case Step.Accumulate(_, _, var input) -> this.startsOf(scopes.of(input).getLast());
                /* Its items are its own, and only exist if there is something in them */
                case Step.Match _, Step.AccumulateWindow _ -> {
                    if (this.isIn(graph.step(id).inputs().getFirst()))
                        this.ofFailures.add(id);
                    yield Set.of();
                }
                case Step step -> step.inputs().isEmpty() ? Set.of() : this.startsOf(step.inputs().getFirst());
            };
            if (!from.isEmpty())
                this.starts.put(id, from);
        }
    }

    private Set<NodeId> startsOf(NodeId step)
    {
        return this.starts.getOrDefault(step, Set.of());
    }

    private Set<NodeId> startsOfAll(List<NodeId> steps)
    {
        return this.starts.keySet().containsAll(steps)
            ? steps.stream().flatMap(step -> this.startsOf(step).stream()).collect(Collectors.toUnmodifiableSet())
            : Set.of()
        ;
    }

    boolean isIn(NodeId step)
    {
        return this.starts.containsKey(step);
    }

    /**
     * @return whether a stream is made from what another one failed on, which is then the first of its sources
     */
    boolean isOfFailures(NodeId stream)
    {
        return this.ofFailures.contains(stream);
    }

    /**
     * @return for each step that goes on after skips, and is in error branches, the starts of those: it only runs if one of
     *         them is taken
     */
    Map<NodeId, Set<NodeId>> ofThoseThatGoOn(StepGraph graph)
    {
        return this.starts.entrySet().stream()
            .filter(step -> graph.step(step.getKey()).goesOnAfterSkips())
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue))
        ;
    }
}
