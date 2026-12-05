package com.noleme.flow;

import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.interruption.Interruption;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Node;
import com.noleme.flow.slice.Slice;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;

import java.util.Collection;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * A node whose value can go on downstream.
 * <p>
 * A node runs once per run, or once per item of the stream it is in. A node bound to another runs where that one does,
 * with two exceptions: {@link #stream} starts a stream, whose nodes run once per item of it, and {@link #accumulate}
 * closes one, and runs where the stream was started. A stream started from the items of another stream runs once per
 * item of that outer stream.
 * <p>
 * Some operations need a node in a given place: {@link #accumulate} needs a node inside a stream, {@link #collect} and
 * {@code sample} a node outside of any stream, and {@link #join} and {@link #waitFor} pair a node with one that runs in
 * the same item, in an item that contains it, or once per run. Compiling the flow ({@link Flow#createPipeline},
 * {@link Flow#createParallel}) checks this, and fails with a {@link CompilationException} otherwise.
 */
public sealed interface FlowOut<O> extends Node permits Source, Pipe, Join, StreamGenerator, StreamAccumulator
{
    /**
     * Binds a transformer, which runs once per value of this node: once per item, inside a stream.
     *
     * @param transformer a Transformer actor
     * @param <NO> the output type of the pipe node
     * @return the resulting Pipe node
     */
    <NO> Pipe<O, NO> pipe(Transformer<O, NO> transformer);

    /**
     * Binds a loader, which runs once per value of this node.
     *
     * @param loader a Loader actor
     * @return the resulting Sink node
     */
    Sink<O> sink(Loader<O> loader);

    /**
     * Joins this node's value with {@code input}'s. One of the two must run in a scope that encloses the other's, or in
     * the same one, and the join runs in the inner of the two, whichever side it is called on:
     * <ul>
     *     <li>a stream item with a value computed once per run, or once per item of an enclosing stream: each item is
     *     paired with that value, and waits for it;</li>
     *     <li>two branches of the same item: they rejoin within that item.</li>
     * </ul>
     * Joining the items of two different streams makes the compilation fail with a {@link CompilationException}: see
     * {@link #join(Latest, BiTransformer)}.
     *
     * @param input the node whose value to join with
     * @param transformer a bi-transformer function for performing the join
     * @param <JI> the input type from the other node
     * @param <JO> the output type of the join
     * @return the resulting Join node
     */
    default <JI, JO> Join<O, JI, JO> join(FlowOut<JI> input, BiTransformer<O, JI, JO> transformer)
    {
        return new Join<>(this, input, transformer);
    }

    /**
     * Joins this node's value with the latest value another stream has produced when the join runs, or none if it
     * hasn't produced any: the join never waits for one. It runs where this node does, once per value of this node.
     * <p>
     * Which value is the latest depends on how the two streams advance, so two runs over the same items may differ. Both
     * must be streams started once per run: otherwise the compilation fails with a {@link CompilationException}.
     *
     * @param latest the node of another stream whose latest value to join with
     * @param transformer a bi-transformer function for performing the join
     * @param <JI> the type of the other stream's value
     * @param <JO> the output type of the join
     * @return the resulting Join node
     */
    @Experimental
    default <JI, JO> Join<O, Optional<JI>, JO> join(Latest<JI> latest, BiTransformer<O, Optional<JI>, JO> transformer)
    {
        return new Join<>(this, latest, transformer);
    }

    /**
     * Starts a stream from this node's value: the supplier creates one generator per value, and each item it generates
     * runs the steps bound downstream, one level deeper.
     *
     * @param generatorSupplier a Generator creation function
     * @param <NO> the type of the stream's items
     * @return the resulting StreamGenerator node
     */
    <NO> StreamGenerator<O, NO> stream(Function<O, Generator<NO>> generatorSupplier);

    /**
     * Closes the innermost stream this node runs in: the accumulator receives the items that completed the branch
     * leading to it, in generation order, once per instance of that stream. It runs where the stream was started: once
     * per run, or once per item of the outer stream, for a stream started from the items of another.
     * <p>
     * Accumulating a node that doesn't run in a stream makes the compilation fail with a {@link CompilationException}.
     *
     * @param accumulator an Accumulator actor
     * @param <N> the output type of the accumulation
     * @return the resulting StreamAccumulator node
     */
    <N> StreamAccumulator<O, N> accumulate(Accumulator<O, N> accumulator);

    /**
     * Accumulates the innermost stream's items into a collection, in generation order.
     *
     * @see #accumulate(Accumulator)
     */
    default StreamAccumulator<O, Collection<O>> accumulate()
    {
        return this.accumulate(input -> input);
    }

    /**
     * Passes the current node's value through once each of {@code others} has completed, and discards their values.
     * Like a join, the resulting node is blocked if one of {@code others} was interrupted or blocked.
     * <p>
     * Each of {@code others} must run in a scope that encloses the current node's, or in the same one: to wait for a
     * whole stream, wait for its accumulator. Waiting for a node of another stream, or waiting in a way that creates a
     * cycle, makes the compilation fail with a {@link CompilationException}.
     *
     * @param others the nodes to wait for
     * @return the resulting node, whose value is the current node's
     */
    Pipe<O, O> waitFor(Node... others);

    /**
     * Collects this node's value into the run's {@code Output}, under {@code name}. Collecting a node that runs in a
     * stream makes the compilation fail with a {@link CompilationException}: accumulate it first.
     *
     * @param name the name the value is collected under
     * @return the resulting Recipient node
     */
    Recipient<O> collect(String name);

    /**
     * @see #collect(String)
     */
    default Recipient<O> collect()
    {
        return this.collect(UUID.randomUUID().toString());
    }

    /**
     * Names this node, for logs, traces and error messages.
     *
     * @return this node
     */
    FlowOut<O> name(String name);

    /**
     * Binds a loader to this node, and returns this node, so the flow can go on from it.
     *
     * @return this node
     */
    default FlowOut<O> driftSink(Loader<O> loader)
    {
        this.sink(loader);
        return this;
    }

    /**
     * Collects this node's value under {@code name}, like {@link #collect(String)} does, and returns this node, so the
     * flow can go on from it. Like collecting, sampling a node that runs in a stream makes the compilation fail with a
     * {@link CompilationException}.
     *
     * @return this node
     */
    default FlowOut<O> sample(String name)
    {
        this.collect(name);
        return this;
    }

    /**
     * Binds the current node into an {@link Interruption}: it interrupts its branch, and lets the rest of the flow go on.
     */
    default Pipe<O, O> interrupt()
    {
        return this.pipe(new Interruption<>());
    }

    /**
     * Binds the current node into an {@link Interruption}: it interrupts its branch when the predicate is satisfied, and
     * lets the rest of the flow go on.
     */
    default Pipe<O, O> interruptIf(Predicate<O> predicate)
    {
        return this.pipe(new Interruption<>(predicate));
    }

    /**
     * Applies a slice to this node, and returns what the slice returns: the node to go on from, or a record of several.
     */
    @Experimental
    default <R> R pipe(Slice<FlowOut<O>, R> slice)
    {
        return slice.apply(this);
    }

    /**
     * Applies a slice that ends the branch to this node, and returns the node it ends with.
     */
    @Experimental
    default <R extends FlowIn<?>> R sink(Slice<FlowOut<O>, R> slice)
    {
        return slice.apply(this);
    }
}
