package com.noleme.flow.interruption;

import com.noleme.flow.actor.transformer.Transformer;

import java.util.Objects;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/12/22
 */
public class Interruption <I> implements Transformer<I, I>
{
    private final Transformer<I, Boolean> condition;

    /**
     * @param condition tells whether an input is interrupted; it may throw, which fails the step
     */
    public Interruption(Transformer<I, Boolean> condition)
    {
        this.condition = Objects.requireNonNull(condition, "condition cannot be null");
    }

    /**
     * An interruption that applies to every input.
     */
    public Interruption()
    {
        this(_ -> true);
    }

    @Override
    public I transform(I input) throws Exception
    {
        if (this.condition.transform(input))
            throw InterruptionException.interrupt();
        return input;
    }
}
