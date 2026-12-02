package com.noleme.flow.internal;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * A flow compiled for execution, shared by every runtime.
 *
 * @param steps every step, by id
 * @param order the steps in an order that respects every requirement, each stream segment as one unit
 * @param requirements for each step, what it waits for: its inputs and the steps it waits for through
 *                     {@code waitFor(…)}, each classified by the scope it reaches
 * @param dependents for each step, the steps that wait for it
 * @param generators for each step that runs once per stream item, its generator; a generator maps to itself
 * @param consumers for each step, how many steps take its value as an input
 */
public record CompiledFlow(
    Map<NodeId, Step> steps,
    List<Unit> order,
    Map<NodeId, List<Requirement>> requirements,
    Map<NodeId, List<NodeId>> dependents,
    Map<NodeId, NodeId> generators,
    Map<NodeId, Integer> consumers
)
{
    public CompiledFlow
    {
        steps = Map.copyOf(steps);
        order = List.copyOf(order);
        requirements = Map.copyOf(requirements);
        dependents = Map.copyOf(dependents);
        generators = Map.copyOf(generators);
        consumers = Map.copyOf(consumers);
    }

    /**
     * @return the generator whose stream the step runs in, if it runs once per item
     */
    public Optional<NodeId> generatorOf(NodeId step)
    {
        return Optional.ofNullable(this.generators.get(step));
    }

    /**
     * @return how many steps take the step's value as an input
     */
    public int consumersOf(NodeId step)
    {
        return this.consumers.getOrDefault(step, 0);
    }
}
