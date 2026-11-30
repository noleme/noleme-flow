package com.noleme.flow.impl.parallel;

import com.noleme.flow.compiler.RunException;

/**
 * A run of a {@link ParallelRuntime} that failed: the first failure's exception is the cause, and later failures are
 * suppressed.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public class ParallelRunException extends RunException
{
    public ParallelRunException(String message)
    {
        super(message);
    }

    public ParallelRunException(String message, Throwable cause)
    {
        super(message, cause);
    }
}
