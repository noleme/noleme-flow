package com.noleme.flow.impl.parallel;

import com.noleme.flow.internal.execution.Closing;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.watch.Watch;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Stream;

/**
 * What a run has to close, which its workers do, and the items and streams that wait for it.
 */
final class Closings
{
    private Executor executor;
    private final Consumer<Report> reports;
    private final Watch watch;
    /* What to close, and what was handed to the executor and hasn't reported yet, by holder */
    private final Queue<Held> held = new ArrayDeque<>();
    private final Map<Slot, Held> running = new HashMap<>();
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
     *
     * @param hasBegun set by the thread that closes it, as it may be handed to several
     */
    private record Held(Slot holder, List<Closing> closings, AtomicBoolean hasBegun) {}

    void add(Slot holder, List<Closing> closings)
    {
        this.held.add(new Held(holder, closings, new AtomicBoolean()));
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
        this.running.put(next.holder(), next);
        this.hand(next);
    }

    /**
     * Does without the executor from now on: it may be busy with something else, or have dropped what it was handed. What it
     * hasn't begun to close goes to virtual threads, and so does what comes next.
     */
    void leaveExecutor()
    {
        this.executor = Thread::startVirtualThread;
        this.running.values().forEach(this::hand);
    }

    private void hand(Held held)
    {
        try {
            this.executor.execute(() -> this.close(held));
        }
        /* Rejected: no worker will close it, and it still has to be */
        catch (RuntimeException | Error _) {
            this.close(held);
        }
    }

    private void close(Held held)
    {
        if (held.hasBegun().compareAndSet(false, true))
            this.reports.accept(this.closed(held));
    }

    private Report.Closed closed(Held held)
    {
        try {
            Closing.runAll(held.closings());
            return new Report.Closed(held.holder(), List.of(), this.watch.now());
        }
        /* Whatever it is: the loop waits for a report */
        catch (Throwable e) {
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
     * The loop took the report about what the holder held.
     */
    void reported(Slot holder)
    {
        this.running.remove(holder);
    }

    int running()
    {
        return this.running.size();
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
