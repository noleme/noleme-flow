package com.noleme.flow.internal.compiler;

import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Which steps know the time of the item they run for.
 *
 * @param byStream for each stream that is given a time, the step that tells it
 * @param timed that step, and those downstream of it, in the streams made from its own too
 */
record Times(Map<NodeId, NodeId> byStream, Set<NodeId> timed)
{
    /**
     * @throws CompilationException if what is given a time isn't a stream started once per run, or has one already
     */
    static Times of(StepGraph graph, Scopes scopes)
    {
        Map<NodeId, NodeId> byStream = new HashMap<>();
        for (NodeId id : scopes.steps())
        {
            if (!(graph.step(id) instanceof Step.ItemTime(_, _, var input, _)))
                continue;

            String relation = "Node " + id + " gives a time to " + input;
            NodeId stream = scopes.rootStreamOf(input, relation);
            if (!(graph.step(stream) instanceof Step.Generate))
                throw new CompilationException(relation + ", whose stream takes its times from the streams it is made from");
            NodeId other = byStream.putIfAbsent(stream, id);
            if (other != null)
                throw new CompilationException(relation + ", whose stream already has one from " + other);
        }

        Set<NodeId> timed = new HashSet<>();
        for (NodeId id : scopes.steps())
        {
            /* A failure has a time if one of the inputs of the step that failed has one, which isn't the case for the step that gives
               items their time */
            var given = graph.step(id) instanceof Step.Caught(_, var from) ? graph.step(from).inputs() : graph.step(id).inputs();
            if (!scopes.isRoot(id) && (graph.step(id) instanceof Step.ItemTime || given.stream().anyMatch(timed::contains)))
                timed.add(id);
        }
        return new Times(byStream, timed);
    }

    boolean isKnownBy(NodeId step)
    {
        return this.timed.contains(step);
    }

    /**
     * @param relation what the steps are used for, as the start of a sentence
     * @throws CompilationException if one of the steps doesn't know the time of its item
     */
    void require(List<NodeId> steps, String relation)
    {
        for (NodeId step : steps)
        {
            if (!this.isKnownBy(step))
                throw new CompilationException(relation + ", but " + step + " has no time: it has to come after a timed(…) in its stream");
        }
    }
}
