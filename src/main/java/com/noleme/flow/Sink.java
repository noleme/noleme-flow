package com.noleme.flow;

import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Fallible;
import com.noleme.flow.node.SimpleNode;

/**
 * Sinks represent a final endpoint node in a DAG.
 * They accept an input from upstream but have no downstream.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/01
 */
public sealed class Sink<I> extends SimpleNode<Loader<I>> implements FlowIn<I>, Fallible<I, Sink<I>> permits Recipient
{
    /**
     *
     * @param actor
     */
    public Sink(Loader<I> actor)
    {
        super(actor);
    }

    /**
     *
     * @param name
     * @return
     */
    public Sink<I> name(String name)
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
    public Sink<I> with(Wrapper wrapper)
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
    public Sink<I> nonFatal()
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
    public Sink<I> nonFatal(Loader<DeadLetter<I>> letters)
    {
        this.absorb(letters);
        return this;
    }
}
