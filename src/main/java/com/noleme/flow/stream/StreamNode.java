package com.noleme.flow.stream;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/12/06
 */
public sealed interface StreamNode permits StreamPipe, StreamSink, StreamJoin
{
}
