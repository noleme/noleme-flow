package com.noleme.flow.impl.parallel;

import com.noleme.flow.internal.definition.Opening;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * What becomes of the value of each step of a flow. It never changes during a run.
 */
final class ValueUses
{
    private final CompiledFlow flow;
    private final Map<NodeId, List<NodeId>> members = new HashMap<>();
    /* For each step whose items a stream's accumulators read, how many of them do */
    private final Map<NodeId, Integer> accumulators = new HashMap<>();
    /* The steps whose last value so far is read */
    private final Set<NodeId> latest = new HashSet<>();
    /* For each step whose value windows read, how many do */
    private final Map<NodeId, Integer> windows;
    /* The steps that open a resource */
    private final Set<NodeId> opens;

    ValueUses(CompiledFlow flow)
    {
        this.flow = flow;
        this.windows = flow.windows();
        this.opens = flow.steps().values().stream().filter(Opening::isDoneBy).map(Step::id).collect(Collectors.toUnmodifiableSet());
        Unit.segments(flow.order()).forEach(segment -> this.members.put(segment.generator(), segment.steps()));
        for (Step step : flow.steps().values())
        {
            if (step instanceof Step.Accumulate(_, _, var input))
                this.accumulators.merge(input, 1, Integer::sum);
            if (step instanceof Step.CombineSoFar(_, _, _, var read))
                this.latest.add(read);
        }
    }

    CompiledFlow flow()
    {
        return this.flow;
    }

    /**
     * @return the steps that run once per item of the generator's stream, and not in a stream that the item starts
     */
    List<NodeId> stepsOf(NodeId generator)
    {
        return this.members.get(generator);
    }

    /**
     * @return how many times the step's value is read, those of windows included
     */
    int consumersOf(NodeId step)
    {
        return this.flow.consumersOf(step) + this.windows.getOrDefault(step, 0);
    }

    /**
     * @return how many accumulators read the step's values
     */
    int accumulatorsOf(NodeId step)
    {
        return this.accumulators.getOrDefault(step, 0);
    }

    /**
     * @return whether the step's last value so far is read
     */
    boolean isLatestRead(NodeId step)
    {
        return this.latest.contains(step);
    }

    /**
     * @return whether the step opens a resource
     */
    boolean isOpened(NodeId step)
    {
        return this.opens.contains(step);
    }
}
