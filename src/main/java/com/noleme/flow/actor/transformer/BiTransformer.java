package com.noleme.flow.actor.transformer;

/**
 * Turns two values into one. It must not mutate its inputs: other steps may read the same instances.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/03
 */
public interface BiTransformer<I1, I2, O>
{
    /**
     *
     * @param input1
     * @param input2
     * @return
     * @throws Exception
     */
    O transform(I1 input1, I2 input2) throws Exception;
}
