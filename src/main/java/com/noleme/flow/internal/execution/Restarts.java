package com.noleme.flow.internal.execution;

import com.noleme.flow.actor.generator.Rewindable;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Which streams of a flow can't start over, or not with which others.
 *
 * @param accumulated the generators whose items are accumulated whole, or go into others that are: some would count twice
 * @param groups for each generator of related streams, those that start over with it, itself included
 * @param bound among them, those whose items wait for other streams, or are kept for them: they have to come again
 */
public record Restarts(Set<NodeId> accumulated, Map<NodeId, Set<NodeId>> groups, Set<NodeId> bound)
{
    public Restarts
    {
        accumulated = Set.copyOf(accumulated);
        groups = Map.copyOf(groups);
        bound = Set.copyOf(bound);
    }

    public static Restarts of(CompiledFlow flow)
    {
        var accumulated = new HashSet<NodeId>();
        var bound = new HashSet<NodeId>();
        flow.steps().forEach((id, step) -> {
            switch (step) {
                case Step.Accumulate(_, _, var input) -> accumulated.addAll(flow.origins(input));
                case Step.Match _, Step.AccumulateWindow _ -> step.inputs().forEach(input -> bound.addAll(flow.origins(input)));
                case Step.CombineLatestWithin(_, _, var input, var latest, _, _) -> {
                    bound.addAll(flow.origins(input.value()));
                    bound.addAll(flow.origins(latest.value()));
                }
                default -> {}
            }
            for (Requirement requirement : flow.requirements().get(id))
            {
                if (requirement instanceof Requirement.Passed(var other, _, _))
                    Stream.of(id, other).forEach(one -> bound.addAll(flow.origins(one)));
            }
        });

        var groups = new HashMap<NodeId, Set<NodeId>>();
        for (Unit unit : flow.order())
        {
            if (!(unit instanceof Unit.Group(var segments)))
                continue;
            var generators = Set.copyOf(segments.stream().map(Unit.Segment::generator).filter(id -> flow.steps().get(id) instanceof Step.Generate).toList());
            generators.forEach(generator -> groups.put(generator, generators));
        }
        return new Restarts(accumulated, groups, bound);
    }

    /**
     * @param rewindable for each generator that was created, whether it's {@link Rewindable}
     * @return why the stream of a new one can't run, if it can't
     */
    Optional<String> refuse(NodeId generator, Map<NodeId, Boolean> rewindable)
    {
        if (rewindable.get(generator) && this.accumulated.contains(generator))
            return Optional.of("The stream of " + generator + " may start over within a run, so it can't be accumulated whole: items would count twice. Windows of it can be");

        var group = this.groups.getOrDefault(generator, Set.of()).stream().filter(rewindable::containsKey).toList();
        var starting = group.stream().filter(rewindable::get).findFirst();
        var stuck = group.stream().filter(one -> !rewindable.get(one) && this.bound.contains(one)).findFirst();
        if (starting.isEmpty() || stuck.isEmpty())
            return Optional.empty();
        return Optional.of("The stream of " + starting.get() + " may start over within a run, along with that of " + stuck.get() + ", whose items can't come again: its generator isn't Rewindable");
    }

    /**
     * @return whether a stream has to be known, for those that come after it
     */
    boolean isRelated(NodeId generator)
    {
        return this.groups.containsKey(generator);
    }
}
