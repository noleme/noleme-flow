package com.noleme.flow;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.compiler.RunningFlow;
import com.noleme.flow.interruption.InterruptionException;

/**
 * A generator or a resource that can end early, when {@linkplain RunningFlow#end() the run has to}.
 * <p>
 * Each run needs its own instance, so only two kinds of objects can implement this interface:
 * <ul>
 *     <li>a {@link Generator}, e.g. one that reads from a queue. If it holds items that it can't give back to its source, it
 *     should provide them first. It then returns {@link Next#stop()}, or {@link Next#end()} if no other run will ever provide the
 *     items that follow</li>
 *     <li>a resource that a node {@linkplain FlowOut#open(Transformer) opens} for a step that takes a long time. The step can
 *     then return the result it has so far, which goes through the rest of the flow as usual, or
 *     {@linkplain InterruptionException#interrupt() interrupt its branch} if this result isn't worth keeping. The resource can
 *     also be the connection that a generator reads from, in order to wake it up if it's waiting for an item</li>
 * </ul>
 * Generators and steps that don't rely on this interface run until they are done: only reading half of a file, for example,
 * would give a result that looks like a complete one.
 * <p>
 * A class that wraps a generator or a resource should pass the call to {@link #end()} on to it, and should only implement this
 * interface if the wrapped object does, so that the type can be relied upon for knowing what can end early.
 */
@Experimental
public interface Endable
{
    /**
     * Called when the run has to end, at most once, and never after {@code close()}:
     * <ul>
     *     <li>for a generator, it is called right before {@link Generator#next()}, by the same thread. If it throws, the run
     *     fails</li>
     *     <li>for a resource, it can be called at any time, by another thread than the one using the resource. The fields it
     *     changes should therefore be {@code volatile}, or protected in some other way. If it throws, the exception is logged,
     *     and the steps using the resource run until they are done</li>
     * </ul>
     */
    void end();
}
