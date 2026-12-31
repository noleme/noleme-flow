package com.noleme.flow;

import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Fallible;
import com.noleme.flow.node.Node;
import com.noleme.flow.node.SimpleNode;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;


/**
 * Pipes are a point of passage in a DAG.
 * They accept an input from upstream which they can alter and pass downstream.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/02/28
 */
public final class Pipe<I, O> extends SimpleNode<Transformer<I, O>> implements FlowIn<I>, FlowOut<O>, Fallible<I, Pipe<I, O>>
{
    /**
     *
     * @param actor
     */
    public Pipe(Transformer<I, O> actor)
    {
        super(actor);
    }

    /**
     * Makes this node wait for {@code other}, as {@code waitFor(…)} does, without creating a node for it.
     */
    Pipe<I, O> requiring(Node other)
    {
        return waitingFor(this, other);
    }

    @Override
    public <N> Pipe<O, N> pipe(Transformer<O, N> transformer)
    {
        var pipe = new Pipe<>(transformer);
        this.bind(pipe);
        return pipe;
    }

    @Override
    public Sink<O> sink(Loader<O> loader)
    {
        var sink = new Sink<>(loader);
        this.bind(sink);
        return sink;
    }

    @Override
    public <JI, JO> Join<O, JI, JO> join(FlowOut<JI> input, BiTransformer<O, JI, JO> transformer)
    {
        return new Join<>(this, input, transformer);
    }

    @Override
    public <N> StreamGenerator<O, N> stream(Transformer<O, Generator<N>> generatorSupplier)
    {
        var pipe = new StreamGenerator<>(generatorSupplier);
        this.bind(pipe);
        return pipe;
    }

    @Override
    public <N> StreamAccumulator<O, N> accumulate(Accumulator<O, N> accumulator)
    {
        var acc = new StreamAccumulator<>(accumulator);
        this.bind(acc);
        return acc;
    }

    @Override
    public Pipe<O, O> waitFor(Node... others)
    {
        return waitingFor(this.pipe(new Marker.Waiting<>()), others);
    }

    /**
     *
     * @param loader
     * @return
     */
    public Pipe<I, O> driftSink(Loader<O> loader)
    {
        this.sink(loader);
        return this;
    }

    @Override
    public Recipient<O> collect(String name)
    {
        Recipient<O> recipient = new Recipient<>(name);
        this.bind(recipient);
        return recipient;
    }

    /**
     *
     * @param name
     * @return
     */
    public Pipe<I, O> sample(String name)
    {
        this.collect(name);
        return this;
    }

    /**
     *
     * @param name
     * @return
     */
    public Pipe<I, O> name(String name)
    {
        this.name = name;
        return this;
    }

    /**
     * Calls this step through a wrapper: several times if it fails, for a limited time, behind a circuit breaker… Each one goes
     * around those before it, and {@code nonFatal(…)} around all of them. To say right after the step.
     *
     * @return this node
     */
    public Pipe<I, O> with(Wrapper wrapper)
    {
        this.wrap(wrapper);
        return this;
    }

    /**
     * Makes a failure of this step skip what depends on it, as an interruption does, instead of failing the run.
     * {@link FlowOut#orElse orElse} tells what comes instead. To say right after the step, once at most.
     * <p>
     * A step that interrupts isn't a failure, neither is one that ends because the run is being stopped.
     *
     * @return this node
     */
    @Override
    public Pipe<I, O> nonFatal()
    {
        return this.nonFatal(_ -> {});
    }

    /**
     * Does the same, and tells of each failure.
     *
     * @param letters is given the value, and why the step failed, possibly for several items at once. If it fails, so does the run:
     *                it can throw the {@linkplain DeadLetter#cause() cause} it's given, if that one has to stop everything
     * @return this node
     */
    @Override
    public Pipe<I, O> nonFatal(Loader<DeadLetter<I>> letters)
    {
        this.absorb(letters);
        return this;
    }
}
