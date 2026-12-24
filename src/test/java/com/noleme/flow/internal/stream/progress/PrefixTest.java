package com.noleme.flow.internal.stream.progress;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class PrefixTest
{
    @Test
    void testOnlyItemsInARowCount()
    {
        var over = new Prefix();
        Assertions.assertEquals(0, over.length());

        for (var step : List.of(new long[] { 2, 0 }, new long[] { 0, 1 }, new long[] { 4, 1 }, new long[] { 1, 3 }, new long[] { 3, 5 }, new long[] { 5, 6 }))
        {
            over.add(step[0]);
            Assertions.assertEquals(step[1], over.length(), "once " + step[0] + " is over");
        }
    }
}
