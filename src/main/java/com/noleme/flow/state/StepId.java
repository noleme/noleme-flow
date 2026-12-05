package com.noleme.flow.state;

import com.noleme.flow.annotation.Experimental;

/**
 * A step of a compiled flow, by its position in it: the same in every process that builds the same graph and
 * compiles it from the same nodes.
 */
@Experimental
public record StepId(int rank) {}
