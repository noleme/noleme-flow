package com.noleme.flow.actor.loader;

/**
 * Takes a value out of the flow, such as to a file or a service. It must not mutate its input: other steps may read the same instance.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/01
 */
public interface Loader<T>
{
    /**
     *
     * @param input
     * @throws Exception
     */
    void load(T input) throws Exception;
}
