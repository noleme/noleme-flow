package com.noleme.flow.internal.execution;

import com.noleme.flow.compiler.RunException;
import com.noleme.flow.compiler.RunningFlow;
import com.noleme.flow.io.output.Output;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

/**
 * A run on a thread of its own. That's a platform thread, which keeps the JVM alive as long as the run goes on: a pipeline
 * computes on it, and would keep a carrier from every other virtual thread.
 */
public final class StartedRun implements RunningFlow
{
    private final FutureTask<Output> task;
    private final Thread thread;
    private final RunSignal signal = new RunSignal();

    private StartedRun(Body body)
    {
        this.task = new FutureTask<>(() -> body.run(this.signal));
        /* It would be a daemon if what starts it is one, such as a virtual thread */
        this.thread = Thread.ofPlatform().name("flow-run").daemon(false).unstarted(this.task);
    }

    /**
     * What a runtime does on the thread of the run.
     */
    @FunctionalInterface
    public interface Body
    {
        Output run(RunSignal signal) throws RunException;
    }

    public static RunningFlow of(Body body)
    {
        var run = new StartedRun(body);
        run.thread.start();
        return run;
    }

    @Override
    public void end()
    {
        this.signal.end();
    }

    @Override
    public boolean end(Duration atMost)
    {
        this.checkCanWait();
        this.end();
        boolean hasEnded = false;
        boolean isInterrupted = false;
        try {
            hasEnded = this.thread.join(atMost);
        }
        catch (InterruptedException _) {
            isInterrupted = true;
        }
        if (!hasEnded)
            this.interrupt();
        while (this.thread.isAlive())
        {
            try {
                this.thread.join();
            }
            /* For a step that forgot the one before */
            catch (InterruptedException _) {
                isInterrupted = true;
                this.interrupt();
            }
        }
        if (isInterrupted)
            Thread.currentThread().interrupt();
        return hasEnded;
    }

    @Override
    public void interrupt()
    {
        this.signal.interrupt();
        this.thread.interrupt();
    }

    @Override
    public Output output() throws RunException, InterruptedException
    {
        this.checkCanWait();
        try {
            return this.task.get();
        }
        catch (ExecutionException e) {
            switch (e.getCause()) {
                case RunException failure -> throw failure;
                case Error error -> throw error;
                case RuntimeException unexpected -> throw unexpected;
                case Throwable other -> throw new IllegalStateException(other);
            }
        }
    }

    /**
     * A step of the run would wait for itself, and an interrupt wouldn't help: {@link #end(Duration)} waits for all of them.
     */
    private void checkCanWait()
    {
        if (Thread.currentThread() == this.thread || this.signal.isRunBy(Thread.currentThread()))
            throw new IllegalStateException("A step can't wait for its own run to be over. It can call end(), without a limit");
    }
}
