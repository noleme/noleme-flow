package com.noleme.flow.internal.stream.progress;

import com.noleme.flow.internal.model.EventTime;

import java.time.Duration;
import java.time.Instant;

/**
 * A stream isn't read while it's past the other one by more than that: what it brings would only wait there.
 */
record Limit(RelatedStream other, Duration distance)
{
    /**
     * @param watermark how far the stream is
     * @return whether it can't be read further for now. A stream that is over, or idle, isn't waited for
     */
    boolean isReached(Instant watermark)
    {
        return !this.other.isOver() && !this.other.isIdle() && EventTime.isPast(watermark, this.other.watermark(), this.distance);
    }
}
