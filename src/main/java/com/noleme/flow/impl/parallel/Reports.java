package com.noleme.flow.impl.parallel;

import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/**
 * What a run's workers post to its loop, in order. Owned by the loop's thread, which has to create it, apart from {@link #post}.
 * <p>
 * Posting takes no memory, which is why this isn't a queue of the JDK: once there is none left, the loop would wait forever for
 * a report that couldn't be posted, while it holds the values that fill the memory.
 */
final class Reports
{
    private final Thread loop = Thread.currentThread();
    /* Those that the loop hasn't seen, from the last one to the first */
    private final AtomicReference<Reporter> posted = new AtomicReference<>();
    /* Those that it has seen, from the first one to the last */
    private Reporter first;

    /**
     * What posts one report, which the loop then asks for.
     */
    abstract static class Reporter
    {
        private Reporter next;

        abstract Report report();
    }

    /**
     * To call from any thread, once per reporter. What it did before happens before the loop asks for its report.
     */
    void post(Reporter reporter)
    {
        Reporter before;
        do {
            before = this.posted.get();
            reporter.next = before;
        }
        while (!this.posted.compareAndSet(before, reporter));
        /* Otherwise the loop was woken up already, and will see this one too */
        if (before == null)
            LockSupport.unpark(this.loop);
    }

    /**
     * Waits for a report. The caller has to ask again if there is none, which may happen at any time.
     *
     * @param isBounded whether to wait for a second at most
     * @return the next report, which is the same until {@link #remove} is called
     */
    Optional<Report> next(boolean isBounded) throws InterruptedException
    {
        if (this.isEmpty() && isBounded)
            LockSupport.parkNanos(this, TimeUnit.SECONDS.toNanos(1));
        else if (this.isEmpty())
            LockSupport.park(this);
        if (Thread.interrupted())
            throw new InterruptedException();

        if (this.first == null)
            this.see();
        return Optional.ofNullable(this.first).map(Reporter::report);
    }

    private void see()
    {
        var reporter = this.posted.getAndSet(null);
        while (reporter != null)
        {
            var before = reporter.next;
            reporter.next = this.first;
            this.first = reporter;
            reporter = before;
        }
    }

    /**
     * To call once the loop is done with the next report.
     */
    void remove()
    {
        var removed = this.first;
        this.first = removed.next;
        removed.next = null;
    }

    boolean isEmpty()
    {
        return this.first == null && this.posted.get() == null;
    }
}
