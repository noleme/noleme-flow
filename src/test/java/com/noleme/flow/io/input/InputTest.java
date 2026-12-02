package com.noleme.flow.io.input;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class InputTest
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

    @Test
    void testAndLeavesTheInputItIsCalledOnUnchanged()
    {
        var name = Input.key(String.class);
        var count = Input.key(Integer.class);
        var first = Input.of(name, "first");

        var second = first.and(count, 2);

        Assertions.assertNotSame(first, second);
        Assertions.assertFalse(first.has(count));
        Assertions.assertEquals("first", second.get(name));
        Assertions.assertEquals(2, second.get(count));
    }

    @Test
    void testAndReplacesAValueInTheNewInputOnly()
    {
        var first = Input.of("name", 1);

        var second = first.and("name", 2);

        Assertions.assertEquals(1, first.get("name"));
        Assertions.assertEquals(2, second.get("name"));
    }

    @Test
    void testAndOnEmptyLeavesEmptyEmpty()
    {
        var key = Input.key(String.class);
        var empty = Input.empty();

        var input = empty.and(key, "value").and("other", 3);

        Assertions.assertSame(Input.empty(), empty);
        Assertions.assertFalse(empty.has(key));
        Assertions.assertFalse(empty.has("other"));
        Assertions.assertTrue(input.has(key));
        Assertions.assertTrue(input.has("other"));
    }
}
