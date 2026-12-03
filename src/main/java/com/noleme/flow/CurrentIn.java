package com.noleme.flow;

import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamIn;

/**
 * Concept representing a {@link Node} with a potential upstream.
 * It features an "input" of type I.
 *
 * CurrentIn nodes include {@link FlowIn} subtypes and {@link com.noleme.flow.stream.StreamIn} subtypes.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/01
 */
public sealed interface CurrentIn<I> extends Node permits FlowIn, StreamIn, Sink
{

}
