package com.noleme.flow.impl.parallel;

import com.noleme.flow.internal.execution.Closing;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.watch.Watch;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.stream.Stream;

/**
 * What a run has to close, which its workers do, and the items and streams that wait for it.
 */
final class Closings
{
    private final Executor executor;
    private final Consumer<Report> reports;
    private final Watch watch;
    /* What to close, and how much of it is being closed */
    private final Queue<Held> held = new ArrayDeque<>();
    private int running;
    /* The items and streams that close once what they hold is closed, and those that don't have to wait for it */
    private final Set<Slot> awaited = new HashSet<>();
    private final Queue<Slot> released = new ArrayDeque<>();

    Closings(Executor executor, Consumer<Report> reports, Watch watch)
    {
        this.watch = watch;
        this.executor = executor;
        this.reports = reports;
    }

    /**
     * What to close, one after the other, and the slot that stands for the item or the stream that holds it.
     */
    private record Held(Slot holder, List<Closing> closings) {}

    void add(Slot holder, List<Closing> closings)
    {
        this.held.add(new Held(holder, closings));
    }

    boolean hasNext()
    {
        return !this.held.isEmpty();
    }

    /**
     * Hands the next one to the executor. It posts one report, whatever happens.
     */
    void closeNext()
    {
        var next = this.held.remove();
        this.running++;
        Runnable task = () -> this.reports.accept(this.close(next));
        try {
            this.executor.execute(task);
        }
        /* Rejected: no worker will close it, and it still has to be */
        catch (RuntimeException | Error _) {
            task.run();
        }
    }

    private Report.Closed close(Held held)
    {
        try {
            Closing.runAll(held.closings());
            return new Report.Closed(held.holder(), List.of(), this.watch.now());
        }
        catch (StepFailure | Error e) {
            var failures = Stream.concat(Stream.of(e), Arrays.stream(e.getSuppressed()))
                .map(failure -> failure instanceof StepFailure
                    ? new Failure(failure.getMessage(), failure.getCause())
                    : Failure.of(held.holder(), failure)
                )
                .toList()
            ;
            return new Report.Closed(held.holder(), failures, this.watch.now());
        }
    }

    /**
     * The loop took a report about one of them.
     */
    void reported()
    {
        this.running--;
    }

    int running()
    {
        return this.running;
    }

    /**
     * The item or the stream closes once what it holds is.
     */
    void await(Slot holder)
    {
        this.awaited.add(holder);
    }

    /**
     * @return whether the item or the stream waited for what was just closed, which it doesn't any more
     */
    boolean isOver(Slot holder)
    {
        return this.awaited.remove(holder);
    }

    /**
     * The item or the stream doesn't wait for what it holds.
     */
    void release(Slot holder)
    {
        this.released.add(holder);
    }

    Optional<Slot> nextReleased()
    {
        return Optional.ofNullable(this.released.poll());
    }
}
