package com.noleme.flow.listener;

import com.noleme.flow.annotation.Experimental;

import java.time.Duration;
import java.util.Optional;

/**
 * Something that happened during a run.
 */
@Experimental
public sealed interface FlowEvent
{
    FlowRun run();

    /**
     * Comes before any other event of the run.
     */
    record RunStarted(FlowRun run) implements FlowEvent {}

    /**
     * A step ran once: for one item, if it's in a stream. Those that run no actor aren't told, nor an {@code orElse} that had
     * its value. An accumulation that adds up its items ran once for each of them.
     *
     * @param waited how long nothing but the runtime kept it from starting: a place among those that {@code Concurrency}
     *               gives, a thread, or the runtime itself. Empty for a pipeline, where nothing waits. An
     *               accumulation that adds up its items is given a few of them at once: the time they take to come doesn't count
     * @param took how long its actor ran, and what {@code nonFatal} tells of its failure. For a generator, that's one call to {@code next()}: how long the source took, or had
     *             nothing to give
     * @param error what the actor threw, if it did: it failed the run, or {@code nonFatal} absorbed it, as the ending tells
     */
    record StepRan(FlowRun run, FlowStep step, Optional<Duration> waited, Duration took, Ending ending, Optional<Throwable> error) implements FlowEvent {}

    /**
     * An item isn't in a result that it could have been in.
     *
     * @param step the step that gave the item's value, or that it was at. A join with a window has one for each side, such as
     *             {@code paid/key} and {@code paid/other key}
     */
    record ItemMissed(FlowRun run, FlowStep step, Reason reason) implements FlowEvent {}

    /**
     * Comes after any other event of the run, however it ended.
     *
     * @param error what the run failed with: what an actor threw, or what went wrong outside of them
     */
    record RunEnded(FlowRun run, Duration took, Optional<Throwable> error) implements FlowEvent {}

    enum Ending
    {
        /** It gave its value; for a generator, an item. */
        COMPLETED,
        /** It was interrupted, by itself or by {@code nonFatal}; for a generator, it had nothing this time. */
        INTERRUPTED,
        /** For a generator only: its stream is over. */
        ENDED,
        /** It threw, which fails the run. */
        FAILED,
    }

    enum Reason
    {
        /** Its time was too far behind its stream. */
        LATE,
        /** It left its window without having matched anything. */
        UNMATCHED,
        /**
         * What it waited for doesn't come in this run, as a stream stopped before: it isn't done, so the next run gets it
         * again. A run that fails, or that is interrupted, doesn't tell those it had.
         */
        DROPPED,
    }
}
