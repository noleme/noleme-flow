package com.noleme.flow.internal.definition;

import com.noleme.flow.actor.transformer.BiTransformer;

/**
 * The actor of a node that takes the value of the first of two others that has one. It says so to the compiler, as a
 * {@link Marker} does.
 */
public record Either<O>() implements BiTransformer<O, O, O>
{
    @Override
    public O transform(O first, O second)
    {
        return first;
    }
}
