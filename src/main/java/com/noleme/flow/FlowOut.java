package com.noleme.flow;

import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.internal.definition.Either;
import com.noleme.flow.internal.definition.Folding;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.internal.definition.Opening;
import com.noleme.flow.interruption.Interruption;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Node;
import com.noleme.flow.slice.Slice;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;
import com.noleme.flow.stream.StreamJoin;
import com.noleme.flow.stream.WindowAccumulator;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * A node whose value can go on downstream.
 * <p>
 * A node runs once per run, or once per item of the stream it is in. A node bound to another runs where that one does,
 * with two exceptions: {@link #stream} starts a stream, whose nodes run once per item of it, and {@link #accumulate}
 * closes one, and runs where the stream was started. A stream started from the items of another stream runs once per
 * item of that outer stream. A join with a window, and an accumulation by window, start a stream too: once per run, from
 * the items of the streams they read.
 * <p>
 * Some operations need a node in a given place: {@link #accumulate} needs a node inside a stream, {@link #collect} and
 * {@code sample} a node outside of any stream, and {@link #join} and {@link #waitFor} pair a node with one that runs in
 * the same item, in an item that contains it, or once per run. Compiling the flow ({@link Flow#createPipeline},
 * {@link Flow#createParallel}) checks this, and fails with a {@link CompilationException} otherwise.
 */
public sealed interface FlowOut<O> extends Node permits Source, Pipe, Join, StreamJoin, StreamGenerator, StreamAccumulator, WindowAccumulator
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
     * Binds a transformer that opens a resource, such as a file, for the nodes that follow. The runtime closes it, however
     * they end: at the end of the item, if this node runs in a stream, or else at the end of the run. What was opened last
     * is closed first.
     * <p>
     * An item isn't over before what it opened is closed: what follows its accumulation, and its callback, come after. If
     * closing fails, so does the run.
     * <p>
     * If the resource is {@link Endable}, it is notified when the run has to end, so that a step using it for a long time can
     * return early.
     * <p>
     * Nothing can read the resource after that: collecting it, accumulating it, or relating it to another stream is
     * refused as the flow is compiled.
     *
     * @param transformer opens the resource, once per value of this node; returning null fails the run
     * @param <R> the type of the resource
     * @return the resulting Pipe node
     */
    default <R extends AutoCloseable> Pipe<O, R> open(Transformer<O, R> transformer)
    {
        return this.pipe(new Opening.Through<>(transformer));
    }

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
     * {@link #join(Window.Keyed, BiTransformer)}, {@link #join(Window.KeyedLast, BiTransformer)},
     * {@link #join(Window.KeyedAll, BiTransformer)} and {@link #join(Window.Last, BiTransformer)}.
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
     * Joins this node's value with the last value of another stream, or with none if it has none. It runs where this node
     * does, once per value of this node.
     * <ul>
     *     <li>{@link Window#latest(FlowOut) Window.latest(node)} is the last value up to the item's own time: the item waits
     *     until the other stream is past it. Both streams need a time.</li>
     *     <li>{@link Window#soFar(FlowOut) Window.soFar(node)} is the last value that is there when the join runs, without
     *     waiting.</li>
     * </ul>
     * Both must be streams started once per run: otherwise the compilation fails with a {@link CompilationException}.
     *
     * @param last what each item joins with
     * @param transformer a bi-transformer function for performing the join
     * @param <JI> the type of the other stream's value
     * @param <JO> the output type of the join
     * @return the resulting Join node
     */
    @Experimental
    default <JI, JO> Join<O, Optional<JI>, JO> join(Window.Last<JI> last, BiTransformer<O, Optional<JI>, JO> transformer)
    {
        return new Join<>(this, last, transformer);
    }

    /**
     * Gives this stream a time, which its items keep downstream. A window needs one on both of its streams.
     * <ul>
     *     <li>The items of a window join take the later of their two times, and those of a window accumulation the end of
     *     their window.</li>
     *     <li>An item behind the stream's watermark is late: a join matches it with nothing, and a window accumulation
     *     takes it only if its window is still open. Its other steps run.</li>
     *     <li>The stream is complete once its generator returns {@code Next.end()}: every window can close. If it returns
     *     {@code Next.stop()} instead, more could come in another run: what waits for more of it is dropped, and the items it came
     *     from aren't done. Either way, the streams that serve it go on until nothing that was read of it waits for them, or
     *     until they can't bring it in this run.</li>
     *     <li>{@code until(…)} ends it where it is, even if its generator has ended: what waits for it is dropped, and what
     *     waits in it doesn't keep other streams going.</li>
     *     <li>An item interrupted before this step has no time: nothing waits for it, and it doesn't keep its stream from
     *     being idle. To leave items out and still tell how far the stream has got, filter after this step.</li>
     *     <li>A stream is timed once: otherwise the compilation fails with a {@link CompilationException}.</li>
     * </ul>
     *
     * @param time the time of an item, as the source knows it
     * @param watermarks how far out of order items may come
     * @return a node with the same value
     */
    @Experimental
    default Pipe<O, O> timed(Transformer<O, Instant> time, Watermarks watermarks)
    {
        return this.pipe(new Marker.Timed<>(time, watermarks));
    }

    /**
     * Joins each item of this stream with every item that its window has for its key. The matches are a stream of their
     * own, one item each: an item with three matches yields three, and an item without any yields none. For one result per
     * item, matched or not, join with {@link Window.OfValues#all() all} the items of the window at once, with the
     * {@link Window.OfValues#latest() latest} one, or with the last one {@link Window.OfValues#soFar() so far}.
     * <p>
     * Both sides keep their items for as long as a match may come. A side that gets so far ahead of the other that what it
     * brings can't match yet isn't read further until the other catches up.
     *
     * @param window what each item joins with, and the keys to compare
     * @param transformer makes an item of the resulting stream from the two that match
     * @param <JI> the type of the other stream's value
     * @param <JO> the output type of the join
     */
    @Experimental
    default <JI, JO> StreamJoin<O, JI, JO> join(Window.Keyed<O, JI> window, BiTransformer<O, JI, JO> transformer)
    {
        return new StreamJoin<>(this, window, transformer);
    }

    /**
     * Joins each item of this stream with the last item that its window has for its key, if there is one. There is one
     * result per item, in this node's own stream.
     * <p>
     * With {@link Window.OfValues#latest() latest()}, an item waits until the other stream is past its window: a value that
     * comes later than the item, but is in its window, is found. While it waits, it doesn't count against the stream's
     * {@code maxParallelism}. If the other stream is idle, the item takes what is there. With
     * {@link Window.OfValues#soFar() soFar()}, it always does. Either way, an item behind its own stream's watermark is late,
     * and what it would find may be gone.
     * <p>
     * A value is kept for as long as an item to come may need it. The other stream isn't read much further than what this one
     * can look for: only up to 10,000 items.
     *
     * @param last what each item joins with, and the keys to compare
     * @param transformer makes the result from an item, and from what its window has
     */
    @Experimental
    default <JI, JO> Join<O, Optional<JI>, JO> join(Window.KeyedLast<O, JI> last, BiTransformer<O, Optional<JI>, JO> transformer)
    {
        return new Join<>(this, last, transformer);
    }

    /**
     * Joins each item of this stream with all the items that its window has for its key, in order of time, then as they were
     * generated. There is one result per item, in this node's own stream, with an empty list if nothing matches.
     * <p>
     * An item waits until the other stream is past its window, as it does for the {@link Window.OfValues#latest() latest} one
     * of them. If the other stream is idle, it takes what is there. An item behind its own stream's watermark is late, and
     * some of what it would find may be gone.
     * <p>
     * Every item of the other stream is kept for as long as an item to come may need it. As with the latest one, that stream
     * isn't read much further than what this one can look for.
     *
     * @param all what each item joins with, and the keys to compare
     * @param transformer makes the result from an item, and from what its window has: a list that can't be modified
     */
    @Experimental
    default <JI, JO> Join<O, List<JI>, JO> join(Window.KeyedAll<O, JI> all, BiTransformer<O, List<JI>, JO> transformer)
    {
        return new Join<>(this, all, transformer);
    }

    /**
     * Accumulates this stream window by window, once its watermark passes the end of each. The results are a stream of
     * their own, one item per window that has items, in order. Windows start at multiples of their size since
     * 1970-01-01T00:00Z: those of a day are UTC days.
     *
     * @param accumulator takes the window's start and its items, in generation order
     */
    @Experimental
    default <N> WindowAccumulator<O, N> accumulate(Window.Tumbling window, BiTransformer<Instant, Collection<O>, N> accumulator)
    {
        return new WindowAccumulator<>(this, window, accumulator);
    }

    /**
     * Passes each item through once a node of another timed stream is past the item's window: once everything that stream
     * has up to the window's end has gone through that node. An item that waits doesn't count against the stream's
     * {@code maxParallelism}. A join with a window needs no wait before it.
     * <p>
     * {@code waitFor(node)} waits up to the item's own time, if both streams are timed.
     */
    @Experimental
    default Pipe<O, O> waitFor(Window window)
    {
        Pipe<O, O> held = this.pipe(new Marker.Held<>(window.after()));
        return held.requiring(window.other());
    }

    /**
     * Starts a stream from this node's value: the supplier creates one generator per value, and each item it generates
     * runs the steps bound downstream, one level deeper.
     *
     * @param generatorSupplier creates the generator, and opens what it reads; it may throw
     * @param <NO> the type of the stream's items
     * @return the resulting StreamGenerator node
     */
    <NO> StreamGenerator<O, NO> stream(Transformer<O, Generator<NO>> generatorSupplier);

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
     * Accumulates the innermost stream's items as {@link #accumulate(Accumulator)} does, one by one as they come: only what
     * they add up to is held, and not all of them.
     * <p>
     * What it adds to belongs to it: {@code add} may modify it, and return it. It never runs twice at once, and gets items in
     * generation order. If it interrupts, that item is left out.
     *
     * @param initial makes what the first item is added to, once per instance of the stream. It's the result if there is no item
     * @param add takes what was added up so far, and one more item
     * @param <S> what the items add up to
     */
    default <S> StreamAccumulator<O, S> accumulate(Extractor<S> initial, BiTransformer<S, O, S> add)
    {
        return this.accumulate(new Folding<>(initial, add));
    }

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
     * To wait for a node of a stream that the current node isn't part of is to wait for that whole stream, whatever becomes of
     * its items, as an accumulator does. Waiting for a node of a stream next to the current node's, unless both are timed (see
     * {@link #waitFor(Window)}), or waiting in a way that creates a cycle, makes the compilation fail with a
     * {@link CompilationException}.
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
     * Binds the current node into an {@link Interruption}: it interrupts its branch when the condition is true, and lets
     * the rest of the flow go on.
     *
     * @param condition tells whether a value goes no further; it may throw, as any actor
     */
    default Pipe<O, O> interruptIf(Transformer<O, Boolean> condition)
    {
        return this.pipe(new Interruption<>(condition));
    }

    /**
     * Goes on with another value if this node was skipped: interrupted, or blocked by an interruption anywhere before it. In a
     * stream, that is told for each item.
     * <p>
     * The fallback only runs if it's needed. As any actor, it may fail, which fails the run, or interrupt, which skips what
     * follows. A node that returned null wasn't skipped.
     * <p>
     * This isn't about failures, unless {@link Pipe#nonFatal() nonFatal()} turns them into interruptions.
     *
     * @param fallback gives the value to go on with
     * @return the resulting node, whose value is this node's, or the fallback's
     */
    default Pipe<O, O> orElse(Extractor<O> fallback)
    {
        return this.pipe(new Marker.Otherwise<>(fallback));
    }

    /**
     * Goes on with the value of this node, or with that of another one if this node was skipped (see {@link #orElse}): this is
     * how branches that don't all run come back together. If both were, so is what follows.
     * <p>
     * Both run, whatever becomes of the other, and are waited for: if both have a value, this node's is taken. As for a join,
     * the other node runs in the same item, in an item that contains it, or once per run, or the other way around.
     *
     * @param other the node to go on with if this one was skipped
     * @return the resulting node, whose value is that of one of both
     */
    default Join<O, O, O> or(FlowOut<O> other)
    {
        return this.join(other, new Either<>());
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
