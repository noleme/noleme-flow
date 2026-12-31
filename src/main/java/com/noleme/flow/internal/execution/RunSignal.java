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
 * What a run is told from the outside, and what it passes it on to. Any thread gives it, and those of the run look at it.
 */
public final class RunSignal
{
    private static final Logger logger = LoggerFactory.getLogger(RunSignal.class);

    private volatile boolean isEnding;
    private volatile boolean isInterrupted;
    /* By identity: a generator may be a record */
    private final Set<Object> told = Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap<>()));
    private final Set<Opened> opened = ConcurrentHashMap.newKeySet();
    /* Those that are running a step, other than the thread of the run */
    private final Set<Thread> workers = ConcurrentHashMap.newKeySet();

    void end()
    {
        this.isEnding = true;
        /* Each on a thread of its own: it waits for the step that it has to end if both are synchronized, and nobody else should */
        this.opened.forEach(resource -> Thread.startVirtualThread(resource::end));
    }

    /**
     * To call before the thread of the run is interrupted: a step that catches the interrupt hides it from the run.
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
     * Runs a step on another thread than the run's, which {@link #isRunBy} knows about meanwhile.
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
     * To call where the generator is about to run: it never has to deal with two threads at once.
     */
    void tell(Generator<?> generator)
    {
        if (this.isEnding && generator instanceof Endable endable && this.told.add(generator))
            endable.end();
    }

    /**
     * To call before anything uses the resource: from then on, it's told at any time.
     *
     * @return what closes it, and has it told nothing more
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
     * Something that a step opened, and that can end. It isn't told once it's closed: by then, it may serve someone else.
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
                logger.warn("What {} opened failed to end, so it goes on until it's done", this.step, e);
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
