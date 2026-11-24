package com.noleme.flow.interruption;

import com.noleme.flow.actor.transformer.Transformer;

import java.util.Objects;
import java.util.function.Predicate;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/12/22
 */
public class Interruption <I> implements Transformer<I, I>
{
    private final Predicate<I> predicate;

    /**
     *
     * @param predicate
     */
    public Interruption(Predicate<I> predicate)
    {
        this.predicate = Objects.requireNonNull(predicate, "An interruption predicate can't be null");
    }

    /**
     * An interruption that applies to every input.
     */
    public Interruption()
    {
        this(_ -> true);
    }

    @Override
    public I transform(I input)
    {
        if (this.predicate.test(input))
            throw InterruptionException.interrupt();
        return input;
    }
}
