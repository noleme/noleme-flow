package com.noleme.flow.actor.generator;

import java.util.function.Function;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/12/08
 */
public class IntegerGenerator implements Generator<Integer>
{
    private final int max;
    private final Function<Integer, Integer> func;
    private int i;

    public IntegerGenerator(int start, int max)
    {
        this(start, max, i -> ++i);
    }

    public IntegerGenerator(int start, int max, Function<Integer, Integer> func)
    {
        this.i = start;
        this.max = max;
        this.func = func;
    }

    @Override
    public Next<Integer> next()
    {
        if (this.i >= this.max)
            return Next.end();
        int value = this.i;
        this.i = this.func.apply(this.i);
        return Next.item(value);
    }
}
