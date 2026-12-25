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
import java.util.stream.Stream;

/**
 * What a run has to close, which its workers do, and the items and streams that wait for it.
 */
final class Closings
{
    private Executor executor;
    private final Reports reports;
    private final Watch watch;
    /* What to close, and what was handed to the executor and hasn't reported yet, by holder */
    private final Queue<Held> held = new ArrayDeque<>();
    private final Map<Slot, Held> running = new HashMap<>();
    /* The items and streams that close once what they hold is closed, and those that don't have to wait for it */
    private final Set<Slot> awaited = new HashSet<>();
    private final Queue<Slot> released = new ArrayDeque<>();

    Closings(Executor executor, Reports reports, Watch watch)
    {
        this.watch = watch;
        this.executor = executor;
        this.reports = reports;
    }

    /**
     * What to close, one after the other, and the slot that stands for the item or the stream that holds it.
     */
    private final class Held extends Reports.Reporter implements Runnable
    {
        private final Slot holder;
        private final List<Closing> closings;
        /* It may be handed to several threads */
        private final AtomicBoolean hasBegun = new AtomicBoolean();
        private Throwable thrown;
        private long at;

        Held(Slot holder, List<Closing> closings)
        {
            this.holder = holder;
            this.closings = closings;
        }

        @Override
        public void run()
        {
            if (!this.hasBegun.compareAndSet(false, true))
                return;

            try {
                Closing.runAll(this.closings);
            }
            catch (Throwable e) {
                this.thrown = e;
            }
            this.at = Closings.this.watch.now();
            Closings.this.reports.post(this);
        }

        @Override
        Report report()
        {
            if (this.thrown == null)
                return new Report.Closed(this.holder, List.of(), this.at);
            var failures = Stream.concat(Stream.of(this.thrown), Arrays.stream(this.thrown.getSuppressed()))
                .map(failure -> failure instanceof StepFailure
                    ? new Failure(failure.getMessage(), failure.getCause())
                    : Failure.of(this.holder, failure)
                )
                .toList()
            ;
            return new Report.Closed(this.holder, failures, this.at);
        }
    }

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
        var next = this.held.element();
        this.running.put(next.holder, next);
        this.held.remove();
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
            this.executor.execute(held);
        }
        /* Rejected: no worker will close it, and it still has to be */
        catch (RuntimeException | Error _) {
            held.run();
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
