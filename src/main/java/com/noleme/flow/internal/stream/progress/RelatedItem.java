package com.noleme.flow.internal.stream.progress;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.model.NodeId;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * An item of a stream that is related to others.
 */
public final class RelatedItem
{
    private final RelatedStream stream;
    private final Scope.Item scope;
    /* How far the stream was before it, once the items before it have their times */
    private Optional<Instant> before = Optional.empty();
    private Optional<Instant> time = Optional.empty();
    /* How many of its steps wait for another stream */
    private int waits;
    /* For each step to come that reads the latest value of a key, that key */
    private final Map<NodeId, Optional<Object>> keys = new HashMap<>();

    /* Items of its stream with the same one run one at a time, as do those made from them */
    private Optional<Object> lane = Optional.empty();

    public RelatedItem(RelatedStream stream, Scope.Item scope)
    {
        this.stream = stream;
        this.scope = scope;
    }

    public Scope.Item scope()
    {
        return this.scope;
    }

    public Optional<Object> lane()
    {
        return this.lane;
    }

    public void setLane(Optional<Object> lane)
    {
        this.lane = lane;
    }

    public RelatedStream stream()
    {
        return this.stream;
    }

    public long index()
    {
        return this.scope.index();
    }

    /**
     * Its turn to have a time has come, whether it gets one or not: each item before it is in the same case.
     *
     * @param before how far its stream is
     */
    void follows(Instant before)
    {
        this.before = Optional.of(before);
    }

    /**
     * @return whether it's known if it has a time
     */
    boolean isTold()
    {
        return this.before.isPresent();
    }

    void setTime(Instant time)
    {
        this.time = Optional.of(time);
    }

    /**
     * @return whether it has a time: without one, it relates to nothing
     */
    public boolean hasTime()
    {
        return this.time.isPresent();
    }

    /**
     * Every step that relates its item to another stream comes after the one that tells its time.
     */
    public Instant time()
    {
        return this.time.orElseThrow(() -> new IllegalStateException("Internal error: the time of " + this.scope + " isn't known"));
    }

    /**
     * While some items before it have no time yet, the stream is no further than it will be.
     */
    public Instant before()
    {
        return this.before.orElse(this.stream.watermark());
    }

    /**
     * @return whether the stream was already past it: what it relates to may be gone
     */
    public boolean isLate()
    {
        return this.time().isBefore(this.before());
    }

    /**
     * One of its steps waits for another stream.
     */
    public void waits()
    {
        if (this.waits++ == 0)
            this.stream.itemWaits();
    }

    /**
     * One of its steps doesn't wait any more.
     */
    public void waited()
    {
        if (--this.waits == 0)
            this.stream.itemWaited();
    }

    /**
     * @return whether one of its steps waits for another stream
     */
    public boolean isWaiting()
    {
        return this.waits > 0;
    }

    /**
     * @param step what will read the latest value of that key
     */
    public void setKey(NodeId step, Object key)
    {
        this.keys.put(step, Optional.ofNullable(key));
    }

    /**
     * @return the key that {@code step} reads the latest value of, null if that is its key: it's only read once
     */
    public Object takeKey(NodeId step)
    {
        return this.keys.remove(step).orElse(null);
    }
}
