package com.noleme.flow.internal.stream.window;

/**
 * A step that relates the items of streams, and what it keeps of them until it has no more use for it.
 */
public sealed interface Windowing permits MatchWindows, TumblingWindows, LatestWindow
{
    /**
     * Works out what follows from where each stream is.
     *
     * @return whether anything did, from which more may follow
     */
    boolean advance();
}
