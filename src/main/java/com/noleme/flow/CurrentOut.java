package com.noleme.flow;

import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.interruption.Interruption;
import com.noleme.flow.node.Node;
import com.noleme.flow.slice.SinkSlice;
import com.noleme.flow.slice.PipeSlice;
import com.noleme.flow.stream.StreamOut;

import java.util.function.Predicate;

/**
 * Concept representing a {@link Node} with a potential downstream.
 * CurrentOut nodes include {@link FlowOut} and {@link com.noleme.flow.stream.StreamOut} subtypes.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/01
 */
public sealed interface CurrentOut<O> extends Node permits FlowOut, StreamOut
{
    /**
     * Binds the current node to a {@link Transformer}, resulting in a new {@link CurrentOut} node.
     *
     * @param transformer a Transformer actor
     * @param <NO> Output type of the pipe node
     * @return the resulting Pipe node
     */
    <NO> CurrentOut<NO> pipe(Transformer<O, NO> transformer);

    /**
     * Binds the current node to a {@link Loader}, resulting in a new {@link CurrentIn} node.
     *
     * @param loader a Loader actor
     * @return the resulting Sink node
     */
    CurrentIn<O> sink(Loader<O> loader);

    /**
     * Passes the current node's value through once each of {@code others} has completed, and discards their values.
     * Like a join, the resulting node is blocked if one of {@code others} was interrupted or blocked.
     * <p>
     * {@code others} are single-value nodes or sinks: to wait for a stream, wait for its accumulator. Waiting for a stream
     * node, or waiting in a way that creates a cycle, makes the compilation fail with a {@link CompilationException}.
     *
     * @param others the nodes to wait for
     * @return the resulting node, whose value is the current node's
     */
    CurrentOut<O> waitFor(Node... others);

    /**
     * Binds the current node into an {@link Interruption}.
     * It will trigger a local interruption and allow the rest of the flow to continue.
     *
     * @return
     */
    default CurrentOut<O> interrupt()
    {
        return this.pipe(new Interruption<>());
    }

    /**
     * Binds the current node into an {@link Interruption}.
     * It will trigger a local interruption if the provided predicate is satisfied, and allow the rest of the flow to continue.
     *
     * @param predicate
     * @return
     */
    default CurrentOut<O> interruptIf(Predicate<O> predicate)
    {
        return this.pipe(new Interruption<>(predicate));
    }

    /**
     * Returns a nondescript {@link CurrentOut} out of the provided {@link PipeSlice}.
     *
     * @param slice
     * @param <NO>
     * @return
     */
    @Experimental
    default <NO> CurrentOut<NO> pipe(PipeSlice<O, NO> slice)
    {
        return slice.out(this);
    }

    @Experimental
    default StreamOut<O> asStream()
    {
        if (this instanceof StreamOut<O> stream)
            return stream;

        throw new RuntimeException("Current non-specific flow is not of StreamOut type, observed type is "+this.getClass().getName());
    }

    @Experimental
    default FlowOut<O> asFlow()
    {
        if (this instanceof FlowOut<O> flow)
            return flow;

        throw new RuntimeException("Current non-specific flow is not of FlowOut type, observed type is "+this.getClass().getName());
    }

    /**
     * Binds to the provided {@link SinkSlice}.
     *
     * @param slice
     * @return
     */
    @Experimental
    default CurrentIn<?> sink(SinkSlice<O> slice)
    {
        return slice.out(this);
    }

    /**
     * Joins the current node with another flow using a bi-transformer join function.
     *
     * @param input Flow with which to join the current flow.
     * @param transformer A bi-transformer function for performing the join.
     * @param <JI> Input type from another flow
     * @param <JO> Output type of the joined flow
     * @return the resulting Join node
     */
    <JI, JO> CurrentOut<JO> join(FlowOut<JI> input, BiTransformer<O, JI, JO> transformer);
}
