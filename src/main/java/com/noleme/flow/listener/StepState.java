package com.noleme.flow.listener;

import com.noleme.flow.annotation.Experimental;

import java.time.Instant;
import java.util.Optional;

/**
 * Where a step of a run is.
 *
 * @param runningItems for a step that starts a stream, how many of its items have a place among {@code maxParallelism}
 * @param waitingItems for a step that starts a stream, how many of its items wait for another stream, or for one with the same key
 * @param values how many of the values it gave are kept, for steps, accumulators or windows
 * @param watermark for a step that starts a stream with a time, how far that one is, once an item told it
 */
@Experimental
public record StepState(long runningItems, long waitingItems, long values, Optional<Instant> watermark) {}
