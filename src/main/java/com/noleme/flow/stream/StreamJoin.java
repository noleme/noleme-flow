package com.noleme.flow.stream;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Window;
import com.noleme.flow.Wrapper;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.BiNode;
import com.noleme.flow.node.Fallible;
import com.noleme.flow.node.Node;

import java.util.Objects;

/**
 * Joins the items of two streams that are in the same window, and starts a stream of its own: one item per match, in the
 * order the matches are found. An item without a match yields nothing.
 */
@Experimental
public final class StreamJoin<I1, I2, O> extends BiNode implements FlowOut<O>, Fallible<I1, StreamJoin<I1, I2, O>>
{
    private final Window.Keyed<I1, I2> window;
    private final BiTransformer<I1, I2, O> actor;
    private int maxParallelism = 1;

    /**
     * @param input the node whose items join
     * @param window what each of them joins with
     * @param actor makes an item of the resulting stream from the two that match
     */
    public StreamJoin(FlowOut<I1> input, Window.Keyed<I1, I2> window, BiTransformer<I1, I2, O> actor)
    {
        super(input, Objects.requireNonNull(window, "window cannot be null").window().other());
        this.window = window;
        this.actor = actor;
    }

    public BiTransformer<I1, I2, O> getActor()
    {
        return this.actor;
    }

    public Window.Keyed<I1, I2> getWindow()
    {
        return this.window;
    }

    public int getMaxParallelism()
    {
        return this.maxParallelism;
    }

    /**
     * Sets how many matches may be in flight at once, as for a generated stream.
     */
    public StreamJoin<I1, I2, O> setMaxParallelism(int factor)
    {
        if (factor < 1)
            throw new IllegalArgumentException("maxParallelism must be 1 or more, got " + factor);

        this.maxParallelism = factor;
        return this;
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
    public StreamJoin<I1, I2, O> driftSink(Loader<O> loader)
    {
        this.sink(loader);
        return this;
    }

    @Override
    public StreamJoin<I1, I2, O> name(String name)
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
    public StreamJoin<I1, I2, O> with(Wrapper wrapper)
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
    public StreamJoin<I1, I2, O> nonFatal()
    {
        return this.nonFatal(_ -> {});
    }

    /**
     * Does the same, and tells of each failure.
     *
     * @param letters is given the item of the stream that joins, and why the step failed, possibly for several items at once. If it fails, so does the run:
     *                it can throw the {@linkplain DeadLetter#cause() cause} it's given, if that one has to stop everything
     * @return this node
     */
    @Override
    public StreamJoin<I1, I2, O> nonFatal(Loader<DeadLetter<I1>> letters)
    {
        this.absorb(letters);
        return this;
    }
}
