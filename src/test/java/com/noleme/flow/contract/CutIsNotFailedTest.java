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
 * A step that gets interrupted because the run is stopping didn't fail, so its item must not be reported as a failure.
 */
class CutIsNotFailedTest
{
    /* Like a lot of code does, this turns the interrupt into another exception, without setting the interrupt flag again */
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

    /* When a step fails, the parallel runtimes interrupt the other steps that are running. A pipeline only runs one step at a time */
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
