package com.noleme.flow.state;

import com.noleme.flow.annotation.Experimental;

/**
 * A hash of a compiled flow's shape: its steps' kinds, their order, and how they are bound. It tells a store
 * which flow a {@link StepId} belongs to. It says nothing of the actors' code, or of what the codecs write.
 */
@Experimental
public record FlowFingerprint(String hash) {}
