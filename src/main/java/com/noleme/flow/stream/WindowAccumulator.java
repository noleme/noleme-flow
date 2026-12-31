package com.noleme.flow.stream;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.FlowIn;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Window;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Fallible;
import com.noleme.flow.node.Node;
import com.noleme.flow.node.SimpleNode;

import java.time.Instant;
import java.util.Collection;
import java.util.Objects;

/**
 * Accumulates a stream window by window, and starts a stream of its own: one item per window that has items, in order.
 */
@Experimental
public final class WindowAccumulator<I, O> extends SimpleNode<BiTransformer<Instant, Collection<I>, O>> implements FlowIn<I>, FlowOut<O>, Fallible<Collection<I>, WindowAccumulator<I, O>>
{
    private final Window.Tumbling window;

    /**
     * @param input the node whose items are accumulated
     * @param window how the items are split
     * @param actor makes an item of the resulting stream from a window's start and its items
     */
    public WindowAccumulator(FlowOut<I> input, Window.Tumbling window, BiTransformer<Instant, Collection<I>, O> actor)
    {
        super(input, actor);
        this.window = Objects.requireNonNull(window, "window cannot be null");
    }

    public Window.Tumbling getWindow()
    {
        return this.window;
    }

    @Override
    public <NO> Pipe<O, NO> pipe(Transformer<O, NO> transformer)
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
    public <NO> StreamGenerator<O, NO> stream(Transformer<O, Generator<NO>> generatorSupplier)
    {
        var generator = new StreamGenerator<>(generatorSupplier);
        this.bind(generator);
        return generator;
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

    @Override
    public Recipient<O> collect(String name)
    {
        var recipient = new Recipient<O>(name);
        this.bind(recipient);
        return recipient;
    }

    @Override
    public WindowAccumulator<I, O> driftSink(Loader<O> loader)
    {
        this.sink(loader);
        return this;
    }

    @Override
    public WindowAccumulator<I, O> name(String name)
    {
        this.name = name;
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
    public WindowAccumulator<I, O> nonFatal()
    {
        return this.nonFatal(_ -> {});
    }

    /**
     * Does the same, and tells of each failure.
     *
     * @param letters is given the items of the window, and why the step failed, possibly for several items at once. If it fails, so does the run:
     *                it can throw the {@linkplain DeadLetter#cause() cause} it's given, if that one has to stop everything
     * @return this node
     */
    @Override
    public WindowAccumulator<I, O> nonFatal(Loader<DeadLetter<Collection<I>>> letters)
    {
        this.absorb(letters);
        return this;
    }
}
