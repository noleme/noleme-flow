package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.compiler.RunException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;

/**
 * A step that is only cut, because its run is interrupted, didn't fail: nobody should be told that its item is a bad one.
 */
class CutIsNotFailedTest
{
    /* As much code does: the interrupt becomes an exception of its own, and the flag isn't set again */
    private static int send(int order, CountDownLatch isSending) throws IOException
    {
        isSending.countDown();
        try {
            Thread.sleep(5_000);
            return order;
        }
        catch (InterruptedException e) {
            throw new IOException("the connection was closed", e);
        }
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testTheRunIsInterrupted(Runtimes runtime) throws Exception
    {
        var isSending = new CountDownLatch(1);
        Set<Integer> refused = ConcurrentHashMap.newKeySet();
        var run = runtime.compile(Flow.from(() -> 1).pipe(order -> send(order, isSending)).nonFatal(letter -> refused.add(letter.value()))).start();
        isSending.await();
        run.interrupt();
        Assertions.assertThrows(RunException.class, run::output);

        Assertions.assertEquals(Set.of(), refused);
    }

    /* The parallel runtimes stop what runs next to a step that fails. A pipeline has nothing that runs next to another */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testAnotherStepFails(Runtimes runtime) throws Exception
    {
        if (runtime.name().contains("PIPELINE") || runtime == Runtimes.CODED_DEFAULT)
            return;
        var isSending = new CountDownLatch(1);
        Set<Integer> refused = ConcurrentHashMap.newKeySet();
        var sent = Flow.from(() -> 1).pipe(order -> send(order, isSending)).nonFatal(letter -> refused.add(letter.value()));
        var other = Flow.from(() -> {
            isSending.await();
            throw new IOException("the disk is full");
        });
        var error = Assertions.assertThrows(RunException.class, () -> runtime.run(sent, other));

        Assertions.assertEquals("the disk is full", error.getCause().getMessage());
        Assertions.assertEquals(Set.of(), refused);
    }
}
