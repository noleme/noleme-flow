package com.noleme.flow.stream;

import com.noleme.flow.CurrentOut;
import com.noleme.flow.FlowOut;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.node.Node;

import java.util.Collection;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/12/01
 */
public sealed interface StreamOut<O> extends CurrentOut<O> permits StreamGenerator, StreamPipe, StreamJoin
{
    /**
     * Binds the current node to a Transformer, resulting in a new StreamPipe node.
     *
     * @param transformer a Transformer actor
     * @param <NO> Output type of the pipe node
     * @return the resulting StreamPipe node
     */
    <NO> StreamPipe<O, NO> pipe(Transformer<O, NO> transformer);

    /**
     * Binds the current node to a Loader, resulting in a new StreamSink node.
     *
     * @param loader a Loader actor
     * @return the resulting StreamSink node
     */
    StreamSink<O> sink(Loader<O> loader);

    /**
     * Each item's value passes through once each of {@code others} has completed: see {@link CurrentOut#waitFor(Node...)}.
     */
    @Override
    StreamPipe<O, O> waitFor(Node... others);

    /**
     * Joins the current stream node with another non-stream flow using a bi-transformer join function.
     *
     * @param input Flow with which to join the current flow.
     * @param transformer A bi-transformer function for performing the join.
     * @param <JI> Input type from another flow
     * @param <JO> Output type of the joined flow
     * @return
     */
    <JI, JO> StreamJoin<O, JI, JO> join(FlowOut<JI> input, BiTransformer<O, JI, JO> transformer);

    /**
     *
     * @param accumulator
     * @param <N>
     * @return
     */
    <N> StreamAccumulator<O, N> accumulate(Accumulator<O, N> accumulator);

    /**
     *
     * @return
     */
    default StreamAccumulator<O, Collection<O>> accumulate()
    {
        return this.accumulate(input -> input);
    }
}
