package com.noleme.flow.impl.parallel;

import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.watch.Watch;

import java.util.function.BooleanSupplier;

/**
 * Runs one dispatched slot on a thread of the executor. Once it has begun, it posts exactly one report, whatever happens.
 */
final class Worker extends Reports.Reporter implements Runnable
{
    private final Slot slot;
    private final Task task;
    private final Reports reports;
    private final Watch watch;
    /* Of the step, once it ran: its outcome, or what escaped it, and when it ended */
    private Outcome outcome;
    private Throwable thrown;
    private long at;
    /* Guarded by this, which is never held while the step runs: the thread running the step, while it does */
    private Thread thread;
    private boolean begun;
    private boolean stopped;
    private boolean interrupted;

    Worker(Slot slot, Task task, Reports reports, Watch watch)
    {
        this.slot = slot;
        this.task = task;
        this.reports = reports;
        this.watch = watch;
    }

    /**
     * Runs the slot's step.
     */
    interface Task
    {
        /**
         * @param isStopped whether the worker was told to stop: a task that runs an actor several times looks at it in between
         */
        Outcome run(BooleanSupplier isStopped);
    }

    Slot slot()
    {
        return this.slot;
    }

    @Override
    public void run()
    {
        if (!this.begin())
            return;

        try {
            this.outcome = this.task.run(this::isStopped);
            /* The flag was cleared as this was thrown, and the thread may be the caller's */
            if (this.outcome instanceof Outcome.Failed(_, InterruptedException _))
                Thread.currentThread().interrupt();
        }
        catch (Throwable e) {
            this.thrown = e;
        }
        finally {
            this.end();
        }
        this.at = this.watch.now();
        this.reports.post(this);
    }

    @Override
    Report report()
    {
        return this.thrown == null ? new Report.Ran(this.outcome, this.at) : new Report.Threw(this.slot, this.thrown, this.at);
    }

    /**
     * Interrupts the step if it runs, and keeps it from running if it hasn't begun.
     *
     * @return whether it has begun: no report comes otherwise
     */
    synchronized boolean stop()
    {
        this.stopped = true;
        if (this.thread != null)
        {
            this.thread.interrupt();
            this.interrupted = true;
        }
        return this.begun;
    }

    private synchronized boolean isStopped()
    {
        return this.stopped;
    }

    private synchronized boolean begin()
    {
        if (this.stopped || this.begun)
            return false;
        this.begun = true;
        this.thread = Thread.currentThread();
        return true;
    }

    private synchronized void end()
    {
        this.thread = null;
        /* The interrupt was meant for this step, not for the next task of a pooled thread */
        if (this.interrupted)
            Thread.interrupted();
    }
}
