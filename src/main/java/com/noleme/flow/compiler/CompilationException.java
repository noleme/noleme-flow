package com.noleme.flow.compiler;

/**
 * A DAG that can't be compiled, such as one with a requirement cycle: a programming error, hence unchecked.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public class CompilationException extends RuntimeException
{
    public CompilationException(String message)
    {
        super(message);
    }

    public CompilationException(String message, Throwable cause)
    {
        super(message, cause);
    }
}
