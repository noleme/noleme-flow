package com.noleme.flow;

import com.noleme.flow.stream.StreamGenerator;

/**
 * @author Pierre Lecerf (pierre.lecerf@illuin.tech)
 */
public sealed interface FlowIn<I> extends CurrentIn<I> permits Pipe, StreamGenerator
{
    
}
