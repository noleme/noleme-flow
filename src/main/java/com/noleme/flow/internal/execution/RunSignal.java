package com.noleme.flow.internal.execution;

import com.noleme.flow.Endable;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.internal.model.NodeId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Tells a run that it has to end, or that it is interrupted, and notifies the generators and opened resources that are
 * {@link Endable}. Any thread can use it to end or interrupt the run, and the threads of the run check it.
 */
public final class RunSignal
{
    private static final Logger logger = LoggerFactory.getLogger(RunSignal.class);

    private volatile boolean isEnding;
    private volatile boolean isInterrupted;
    /* The generators that were already notified, compared by identity since a generator can be a record */
    private final Set<Object> told = Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap<>()));
    private final Set<Opened> opened = ConcurrentHashMap.newKeySet();
    /* The threads that are running a step, apart from the thread of the run */
    private final Set<Thread> workers = ConcurrentHashMap.newKeySet();

    void end()
    {
        this.isEnding = true;
        /* Each resource is notified on its own thread: if its end() is synchronized with the step that uses it, only that thread
           has to wait for the step */
        this.opened.forEach(resource -> Thread.startVirtualThread(resource::end));
    }

    /**
     * Has to be called before interrupting the thread of the run: a step may catch the interrupt, which the run would then miss.
     */
    void interrupt()
    {
        this.isInterrupted = true;
    }

    public boolean isEnding()
    {
        return this.isEnding;
    }

    public boolean isInterrupted()
    {
        return this.isInterrupted;
    }

    /**
     * Runs a step on a thread other than the run's own. {@link #isRunBy} returns true for this thread in the meantime.
     */
    public <O> O within(Supplier<O> step)
    {
        this.workers.add(Thread.currentThread());
        try {
            return step.get();
        }
        finally {
            this.workers.remove(Thread.currentThread());
        }
    }

    boolean isRunBy(Thread thread)
    {
        return this.workers.contains(thread);
    }

    /**
     * Notifies a generator if the run has to end. This has to be called right before the generator runs and on the same thread, so
     * that two threads never use the generator at once.
     */
    void tell(Generator<?> generator)
    {
        if (this.isEnding && generator instanceof Endable endable && this.told.add(generator))
            endable.end();
    }

    /**
     * Registers a resource, which is notified when the run has to end, or immediately if the run is already ending. This has to be
     * called before any step uses the resource.
     *
     * @return an object that closes the resource, which isn't notified anymore after that
     */
    AutoCloseable opened(NodeId step, AutoCloseable resource)
    {
        if (!(resource instanceof Endable endable))
            return resource;

        var ending = new Opened(step, endable, resource);
        this.opened.add(ending);
        if (this.isEnding)
            ending.end();
        return ending;
    }

    /**
     * An {@link Endable} resource that was opened by a step. It isn't notified once it's closed, as something else may already be
     * using it, e.g. if it comes from a pool.
     */
    private final class Opened implements AutoCloseable
    {
        private final NodeId step;
        private final Endable endable;
        private final AutoCloseable resource;
        private boolean isOver;

        private Opened(NodeId step, Endable endable, AutoCloseable resource)
        {
            this.step = step;
            this.endable = endable;
            this.resource = resource;
        }

        synchronized void end()
        {
            if (this.isOver)
                return;
            this.isOver = true;
            try {
                this.endable.end();
            }
            catch (Throwable e) {
                logger.warn("The resource opened by {} has thrown an exception when asked to end, the steps using it will run until they are done", this.step, e);
            }
        }

        @Override
        public void close() throws Exception
        {
            RunSignal.this.opened.remove(this);
            synchronized (this) {
                this.isOver = true;
            }
            this.resource.close();
        }
    }
}
