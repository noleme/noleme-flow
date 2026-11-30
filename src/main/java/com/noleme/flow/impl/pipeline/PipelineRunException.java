package com.noleme.flow.impl.pipeline;

import com.noleme.flow.compiler.RunException;

/**
 * A run of a {@link PipelineRuntime} that failed: the failing actor's exception is the cause.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public class PipelineRunException extends RunException
{
    public PipelineRunException(String message)
    {
        super(message);
    }

    public PipelineRunException(String message, Throwable cause)
    {
        super(message, cause);
    }
}
