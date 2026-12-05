package com.noleme.flow;

import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;
import com.noleme.flow.stream.WindowAccumulator;

/**
 * A node that takes the value of one node upstream. A {@link Join}, which takes two, is a {@link FlowOut} only.
 */
public sealed interface FlowIn<I> extends Node permits Pipe, Sink, StreamGenerator, StreamAccumulator, WindowAccumulator
{

}
