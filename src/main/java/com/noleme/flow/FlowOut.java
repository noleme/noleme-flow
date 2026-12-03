package com.noleme.flow;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;

import java.util.UUID;
import java.util.function.Function;

/**
 * Concept representing a lead {@link Node} with a potential downstream.
 * It features an "output" of type O which can be processed by a {@link Pipe}, {@link Join} or {@link Sink}.
 *
 * FlowOut nodes include {@link Source}, {@link Pipe}, {@link Join} and {@link com.noleme.flow.stream.StreamAccumulator}.
 *
 * @author Pierre Lecerf (pierre@illuin.tech)
 * Created on 2021/11/05
 */
public sealed interface FlowOut<O> extends CurrentOut<O> permits Source, Pipe, Join, StreamAccumulator
{
    /**
     * Binds the current node to a Transformer, resulting in a new Pipe node.
     *
     * @param transformer a Transformer actor
     * @param <NO> Output type of the pipe node
     * @return the resulting Pipe node
     */
    <NO> Pipe<O, NO> pipe(Transformer<O, NO> transformer);

    /**
     * Binds the current node to a Loader, resulting in a new Sink node.
     *
     * @param loader a Loader actor
     * @return the resulting Sink node
     */
    Sink<O> sink(Loader<O> loader);

    @Override
    Pipe<O, O> waitFor(Node... others);

    /**
     * Joins the current node with another flow using a bi-transformer join function.
     *
     * @param input Flow with which to join the current flow.
     * @param transformer A bi-transformer function for performing the join.
     * @param <JI> Input type from another flow
     * @param <JO> Output type of the joined flow
     * @return the resulting Join node
     */
    <JI, JO> Join<O, JI, JO> join(FlowOut<JI> input, BiTransformer<O, JI, JO> transformer);

    /**
     * Initiates a stream from the current node, results in a new StreamGenerator node.
     *
     * @param generatorSupplier a Generator creation function
     * @param <NO> Output type of the stream generator node
     * @return the resulting StreamGenerator node
     */
    <NO> StreamGenerator<O, NO> stream(Function<O, Generator<NO>> generatorSupplier);

    /**
     *
     * @param name
     * @return
     */
    Recipient<O> collect(String name);

    /**
     *
     * @return
     */
    default Recipient<O> collect()
    {
        return this.collect(UUID.randomUUID().toString());
    }
}
