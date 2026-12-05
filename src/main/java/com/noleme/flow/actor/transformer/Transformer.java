package com.noleme.flow.actor.transformer;

import com.noleme.flow.actor.extractor.Extractor;

/**
 * Turns one value into another. It must not mutate its input: other steps may read the same instance.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/02/26
 */
public interface Transformer<I, O>
{
    /**
     *
     * @param input
     * @return
     * @throws Exception
     */
    O transform(I input) throws Exception;

    /**
     * Allows the use of a Transformer contract as an Extractor provided a given input.
     *
     * @param input
     * @return
     */
    default Extractor<O> asExtractor(I input)
    {
        return () -> this.transform(input);
    }
}
