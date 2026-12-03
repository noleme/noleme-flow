package com.noleme.flow.stream;

import com.noleme.flow.CurrentIn;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/12/01
 */
public sealed interface StreamIn<I> extends CurrentIn<I> permits StreamPipe, StreamSink, StreamAccumulator
{

}
