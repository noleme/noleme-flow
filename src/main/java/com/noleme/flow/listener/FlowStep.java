package com.noleme.flow.listener;

import com.noleme.flow.annotation.Experimental;

import java.util.Optional;

/**
 * A step of a flow, as a listener knows it. Steps for which all of this is the same are one.
 *
 * @param name the name of its node, or else the type of its actor. If slices created it, their path comes first, as in
 *             {@code quote#2/parse}. Empty for a step without a name whose actor is a lambda, a method reference or an
 *             anonymous class, and for a generator without a name, unless its supplier has a type of its own
 * @param label how errors and logs call it: its name, or else the node's kind and the line that created it, such as
 *              {@code Pipe(Orders.java:42)}. An edit of the file may change it
 * @param isTimed whether it starts a stream that is given a time
 */
@Experimental
public record FlowStep(Optional<String> name, String label, Kind kind, boolean isTimed)
{
    public enum Kind
    {
        /** It runs an actor, or passes a value on. */
        STEP,
        /** It asks a source for the items of a stream. */
        GENERATOR,
        /** It makes the items of a stream from those of others: a join with a window, or the accumulation of one. */
        WINDOW,
    }
}
