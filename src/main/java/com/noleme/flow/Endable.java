package com.noleme.flow;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.compiler.RunningFlow;
import com.noleme.flow.interruption.InterruptionException;

/**
 * Something that can end early when its run {@linkplain RunningFlow#end() has to}. Each run needs one of its own, so it's either:
 * <ul>
 *     <li>a {@link Generator}, such as one that reads a queue. It gives what it already took, if it can't give it back, then returns
 *     {@link Next#stop()}, or {@link Next#end()} if nobody will ever give what follows</li>
 *     <li>what a node {@linkplain FlowOut#open(Transformer) opens} for a step that takes long. The step returns what it has so far,
 *     which goes on as a whole result would, or {@linkplain InterruptionException#interrupt() interrupts} if that's worth nothing.
 *     It can also be the connection that a generator waits on, and wake it up</li>
 * </ul>
 * Whatever isn't {@code Endable} goes on to its own end: a file that is cut in the middle would give a result that looks like a
 * whole one. What wraps another is only {@code Endable} if the other is, and passes it on: whoever sees this type can count on it.
 */
@Experimental
public interface Endable
{
    /**
     * The run has to end. Called once at most, and never after {@code close()}:
     * <ul>
     *     <li>for a generator, just before a call to {@link Generator#next()} and by the same thread. If this fails, so does the
     *     run</li>
     *     <li>for what a node opened, at any time and by another thread than the steps that use it: what this changes has to be
     *     {@code volatile}, or safe in another way. If this fails, it's logged, and the steps go on</li>
     * </ul>
     */
    void end();
}
