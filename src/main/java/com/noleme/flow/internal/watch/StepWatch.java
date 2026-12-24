package com.noleme.flow.internal.watch;

import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.listener.FlowStep;
import com.noleme.flow.listener.StepState;

import java.time.Instant;
import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The counts of a step. Only the thread that owns the run changes them, so a plain read and an opaque write are enough, and any
 * other thread reads a recent value.
 */
final class StepWatch
{
    private final FlowStep step;
    private final AtomicLong open = new AtomicLong();
    private final AtomicLong waiting = new AtomicLong();
    private final AtomicLong values = new AtomicLong();
    /* Of each stream that isn't over: several nodes may be this step */
    private final Map<NodeId, Instant> watermarks = new ConcurrentHashMap<>();

    StepWatch(FlowStep step)
    {
        this.step = step;
    }

    FlowStep step()
    {
        return this.step;
    }

    void open(int items)
    {
        add(this.open, items);
    }

    void waiting(int items)
    {
        add(this.waiting, items);
    }

    void keep(int values)
    {
        add(this.values, values);
    }

    void reached(NodeId stream, Instant watermark)
    {
        this.watermarks.put(stream, watermark);
    }

    void over(NodeId stream)
    {
        this.watermarks.remove(stream);
    }

    StepState state()
    {
        long waiting = this.waiting.getOpaque();
        /* The two counts are read one after the other, and may have changed in between */
        return new StepState(Math.max(0, this.open.getOpaque() - waiting), waiting, this.values.getOpaque(), this.watermarks.values().stream().min(Comparator.naturalOrder()));
    }

    private static void add(AtomicLong count, long change)
    {
        count.setOpaque(count.getPlain() + change);
    }
}
