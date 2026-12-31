package com.noleme.flow.node;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Join;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Source;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.stream.StreamJoin;
import com.noleme.flow.stream.WindowAccumulator;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * A node whose failures can be handled by the flow itself, instead of stopping the run.
 * <p>
 * Each call to {@code onError(…)} adds an error branch to the node, for all of its failures or for some of them. When its step
 * fails, the branches are checked in the order they were added, and only the first one that matches the failure runs. If there
 * is none, the failure goes to {@code nonFatal(…)} if it was called on the node, otherwise the run fails.
 * <p>
 * {@code failures(…)} adds the same branches as {@code onError(…)}, but returns the first node of the branch. This makes it
 * possible to merge several branches together, or to merge one of them back into the main flow:
 * {@code price.or(price.failures().pipe(letter -> catalogue.find(letter.value())))}.
 * <p>
 * The first node of a branch provides a {@link DeadLetter}, which holds the value the step was given, and the exception it
 * threw. In a stream, the branch is a part of the item that failed, which isn't over until the branch is. Nodes that depend on
 * the step are skipped, as they would be after an interruption, so {@link FlowOut#orElse orElse} and {@link FlowOut#or or} can
 * provide another value.
 * <p>
 * If a branch isn't used, none of its nodes run, not even an {@code orElse}. A node that joins or waits for a node of the branch
 * is a part of it as well. If a node of the branch fails, its failure is handled like that of any other node.
 * <p>
 * These methods have to be called right after the step, and after {@code with(…)}, as failures are only handled once the
 * wrappers have given up. An interruption isn't a failure, and neither is an exception that a step throws because the run is
 * being stopped.
 *
 * @param <I> the type of the value given to the step, see {@link DeadLetter#value()}
 * @param <N> the type of the node
 */
@Experimental
public sealed interface Fallible<I, N extends Fallible<I, N>> extends Node permits Source, Pipe, Join, Sink, StreamJoin, WindowAccumulator
{
    /**
     * Adds an error branch that handles every failure that the previous branches don't.
     *
     * @param branch receives the first node of the branch, and binds other nodes to it; it is called once, before this method
     *               returns
     * @return this node
     */
    default N onError(Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.bind(this.failures(), branch);
    }

    /**
     * Adds an error branch that handles exceptions of a given type, including its subclasses. Only the exception itself is
     * checked, not its cause.
     *
     * @param type the type of the exceptions to handle
     * @param branch receives the first node of the branch, and binds other nodes to it
     * @return this node
     */
    default N onError(Class<? extends Exception> type, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.bind(this.failures(type), branch);
    }

    /**
     * Adds an error branch that handles the exceptions satisfying a condition.
     *
     * @param condition takes the exception, and returns whether the branch handles it; it is called on the thread that ran the
     *                  step, and the run fails if it throws
     * @param branch receives the first node of the branch, and binds other nodes to it
     * @return this node
     */
    default N onError(Transformer<Exception, Boolean> condition, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.bind(this.failures(condition), branch);
    }

    /**
     * Adds an error branch that handles the failures satisfying a condition on the value the step was given, the exception, or
     * both.
     *
     * @param condition takes the value the step was given and the exception, and returns whether the branch handles the failure;
     *                  it is called on the thread that ran the step, and the run fails if it throws
     * @param branch receives the first node of the branch, and binds other nodes to it
     * @return this node
     */
    default N onError(BiTransformer<I, Exception, Boolean> condition, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.bind(this.failures(condition), branch);
    }

    /**
     * Adds an error branch that handles every failure, provided that the value of another node satisfies a condition, e.g. if a
     * backup service is available.
     * <p>
     * As for a join, the other node has to run in the same item, in an item that contains it, or once per run. The step always
     * waits for it, even though its value is only used if the step fails. If the other node is skipped, the step still runs, but
     * this branch is ignored.
     *
     * @param other the node whose value is checked
     * @param condition takes the value of the other node, and returns whether the branch handles the failure; it is called on the
     *                  thread that ran the step, and the run fails if it throws
     * @param branch receives the first node of the branch, and binds other nodes to it
     * @return this node
     */
    default <C> N onError(FlowOut<C> other, Transformer<C, Boolean> condition, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.bind(this.failures(other, condition), branch);
    }

    /**
     * Adds the same branch as {@link #onError(Consumer)}.
     *
     * @return the first node of the branch
     */
    default FlowOut<DeadLetter<I>> failures()
    {
        return this.failures(Exception.class);
    }

    /**
     * Adds the same branch as {@link #onError(Class, Consumer)}.
     *
     * @return the first node of the branch
     */
    default FlowOut<DeadLetter<I>> failures(Class<? extends Exception> type)
    {
        return AbstractNode.base(this).branch(new Marker.Caught<>(type, Optional.empty(), Optional.empty()));
    }

    /**
     * Adds the same branch as {@link #onError(Transformer, Consumer)}.
     *
     * @return the first node of the branch
     */
    default FlowOut<DeadLetter<I>> failures(Transformer<Exception, Boolean> condition)
    {
        Objects.requireNonNull(condition, "condition cannot be null");
        return this.failures((_, cause) -> condition.transform(cause));
    }

    /**
     * Adds the same branch as {@link #onError(BiTransformer, Consumer)}.
     *
     * @return the first node of the branch
     */
    default FlowOut<DeadLetter<I>> failures(BiTransformer<I, Exception, Boolean> condition)
    {
        return AbstractNode.base(this).branch(new Marker.Caught<>(Exception.class, Optional.of(condition), Optional.empty()));
    }

    /**
     * Adds the same branch as {@link #onError(FlowOut, Transformer, Consumer)}.
     *
     * @return the first node of the branch
     */
    default <C> FlowOut<DeadLetter<I>> failures(FlowOut<C> other, Transformer<C, Boolean> condition)
    {
        Objects.requireNonNull(other, "other cannot be null");
        Objects.requireNonNull(condition, "condition cannot be null");
        BiTransformer<C, Exception, Boolean> matches = (value, _) -> condition.transform(value);
        return AbstractNode.base(this).branch(new Marker.Caught<>(Exception.class, Optional.of(matches), Optional.of(other)));
    }

    /**
     * Turns the failures that no error branch handles into interruptions: the nodes that depend on this one are skipped, and the
     * run goes on.
     *
     * @return this node
     */
    N nonFatal();

    /**
     * Same as {@link #nonFatal()}, and passes each of these failures to a loader.
     *
     * @param letters receives the failures, possibly for several items at once; the run fails if it throws
     * @return this node
     */
    N nonFatal(Loader<DeadLetter<I>> letters);

    @SuppressWarnings("unchecked")
    private N bind(FlowOut<DeadLetter<I>> start, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        Objects.requireNonNull(branch, "branch cannot be null");
        branch.accept(start);
        return (N) this;
    }
}
