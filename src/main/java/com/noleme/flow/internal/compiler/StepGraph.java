package com.noleme.flow.internal.compiler;

import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.OnError;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamGenerator;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The steps of a flow and what they wait for, as its nodes give them.
 *
 * @param order every step, in the order their nodes were discovered, then those that tell the keys of windows
 * @param rank the position of each step in that order
 * @param requirements for each step, those it waits for
 * @param dependents for each step, those that wait for it
 * @param stops for each step that ends a stream, that stream's generator
 * @param onErrors for each step whose failures don't all fail the run, how they are handled
 */
record StepGraph(
    List<NodeId> order,
    Map<NodeId, Integer> rank,
    Map<NodeId, Step> steps,
    Map<NodeId, List<NodeId>> requirements,
    Map<NodeId, List<NodeId>> dependents,
    Map<NodeId, NodeId> stops,
    Map<NodeId, OnError> onErrors
)
{
    /**
     * @return the steps of the whole graph connected to the given nodes. The same graph, built the same way, always gives
     *         the same order
     */
    static StepGraph of(Collection<? extends Node> nodes)
    {
        List<Node> discovered = discover(nodes);
        var graph = new StepGraph(new ArrayList<>(), new HashMap<>(), new HashMap<>(), new HashMap<>(), new HashMap<>(), new HashMap<>(), new HashMap<>());

        Map<Node, NodeId> ids = new HashMap<>();
        var origins = new Origins(discovered);
        for (Node node : discovered)
            ids.put(node, origins.in(NodeId.of(node, Names.of(node)), node));

        for (Node node : discovered)
        {
            graph.add(Steps.of(node, ids.get(node), ids::get), node.getRequirements().stream().map(ids::get).distinct().toList());
            graph.dependents.get(ids.get(node)).addAll(node.getRequiredBy().stream().map(ids::get).distinct().toList());
            Steps.onErrorOf(node, ids::get).ifPresent(onError -> graph.onErrors.put(ids.get(node), onError));
            if (node instanceof StreamGenerator<?, ?> generator)
                generator.getSignals().forEach(signal -> graph.stops.put(ids.get(signal), ids.get(generator)));
        }
        for (Node node : discovered)
            graph.addKeys(node, graph.step(ids.get(node)));
        return graph;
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

    private void add(Step step, List<NodeId> required)
    {
        this.order.add(step.id());
        this.rank.put(step.id(), this.rank.size());
        this.steps.put(step.id(), step);
        this.requirements.put(step.id(), new ArrayList<>(required));
        this.dependents.put(step.id(), new ArrayList<>());
    }

    private void addKeys(Node node, Step step)
    {
        for (Step.ItemKey key : Steps.keysOf(node, step))
        {
            this.add(key, List.of(key.input()));
            this.dependents.get(key.input()).add(key.id());
        }
        for (NodeId key : Steps.requiredKeysOf(step))
        {
            this.requirements.get(step.id()).add(key);
            this.dependents.get(key).add(step.id());
        }
    }

    Step step(NodeId id)
    {
        return this.steps.get(id);
    }

    /**
     * @return how many steps consume each value, for the values that are consumed at all. This includes the steps that only use a
     *         value in the condition of an error branch. It doesn't include a {@link Step.Match}, which reads its values as windows
     *         do, nor a {@link Step.Caught}, which doesn't use the value of the step before it
     */
    Map<NodeId, Integer> consumers()
    {
        Map<NodeId, Integer> consumers = new HashMap<>();
        for (Step step : this.steps.values())
        {
            if (step instanceof Step.Match || step instanceof Step.Caught)
                continue;
            for (NodeId input : step.inputs())
                consumers.merge(input, 1, Integer::sum);
        }
        for (OnError onError : this.onErrors.values())
            onError.others().forEach(other -> consumers.merge(other, 1, Integer::sum));
        return consumers;
    }
}
