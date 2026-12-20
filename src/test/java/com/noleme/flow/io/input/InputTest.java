package com.noleme.flow.io.input;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class InputTest
{
    @Test
    void testEmptyAndReturnsANewInput()
    {
        var key = Input.key(String.class);

        var input = Input.empty().and(key, "value");

        Assertions.assertEquals("value", input.get(key));
        Assertions.assertFalse(Input.empty().has(key));
    }

    @Test
    void testEmptyAndWithAStringIdentifier()
    {
        var input = Input.empty().and("name", 42);

        Assertions.assertEquals(42, input.get("name"));
        Assertions.assertFalse(Input.empty().has("name"));
    }
}
