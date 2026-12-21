package com.noleme.flow;

import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.generator.IntegerGenerator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.noleme.flow.Flow.nonFatal;

/**
 * @author Pierre LECERF (pierre@noleme.com)
 * Created on 09/11/2022
 */
public class FlowTest
{
    @Test
    public void testNonFatal_extractor()
    {
        var probeSink = new AtomicInteger(0);
        var nfSource = Flow
            .from(nonFatal(() -> {
                throw new Exception();
            }))
            .sink(i -> probeSink.addAndGet(1))
        ;
        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfSource).run());
        Assertions.assertEquals(0, probeSink.get());
    }

    @Test
    public void testNonFatal_extractor_nonTriggered()
    {
        var probeSink = new AtomicInteger(0);
        var nfSource = Flow
            .from(nonFatal(() -> 1))
            .sink(probeSink::addAndGet)
        ;
        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfSource).run());
        Assertions.assertEquals(1, probeSink.get());
    }

    @Test
    public void testNonFatal_extractorWithConsumer()
    {
        var probeSink = new AtomicInteger(0);
        var probeConsumer = new AtomicInteger(0);
        var nfSource = Flow
            .from(nonFatal(() -> {
                throw new Exception();
            }, e -> probeConsumer.addAndGet(1)))
            .sink(i -> probeSink.addAndGet(1))
        ;

        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfSource).run());
        Assertions.assertEquals(0, probeSink.get());
        Assertions.assertEquals(1, probeConsumer.get());
    }

    @Test
    public void testNonFatal_transformer()
    {
        var probeSink = new AtomicInteger(0);
        var nfPipe = Flow
            .from(() -> 1)
            .pipe(nonFatal((Transformer<Integer, Integer>) i -> {
                throw new Exception();
            }))
            .sink(i -> probeSink.addAndGet(1))
        ;

        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfPipe).run());
        Assertions.assertEquals(0, probeSink.get());
    }

    @Test
    public void testNonFatal_transformer_nonTriggered()
    {
        var probeSink = new AtomicInteger(0);
        var nfPipe = Flow
            .from(() -> 1)
            .pipe(nonFatal((Transformer<Integer, Integer>) i -> i))
            .sink(probeSink::addAndGet)
        ;

        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfPipe).run());
        Assertions.assertEquals(1, probeSink.get());
    }

    @Test
    public void testNonFatal_transformerWithConsumer()
    {
        var probeSink = new AtomicInteger(0);
        var probeConsumer = new AtomicInteger(0);
        var nfPipe = Flow
            .from(() -> 1)
            .pipe(nonFatal((Transformer<Integer, Integer>) i -> {
                throw new Exception();
            }, e -> probeConsumer.addAndGet(1)))
            .sink(i -> probeSink.addAndGet(1))
        ;

        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfPipe).run());
        Assertions.assertEquals(0, probeSink.get());
        Assertions.assertEquals(1, probeConsumer.get());
    }

    @Test
    public void testNonFatal_bitransformer()
    {
        var probeSink = new AtomicInteger(0);
        var nfPipe0 = Flow.from(() -> 1);
        var nfPipe1 = Flow
            .from(() -> 1)
            .join(nfPipe0, nonFatal((a, b) -> {
                throw new Exception();
            }))
            .sink(i -> probeSink.addAndGet(1))
        ;

        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfPipe1).run());
        Assertions.assertEquals(0, probeSink.get());
    }

    @Test
    public void testNonFatal_bitransformer_nonTriggered()
    {
        var probeSink = new AtomicInteger(0);
        var nfPipe0 = Flow.from(() -> 1);
        var nfPipe1 = Flow
            .from(() -> 1)
            .join(nfPipe0, nonFatal(Integer::sum))
            .sink(probeSink::addAndGet)
        ;

        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfPipe1).run());
        Assertions.assertEquals(2, probeSink.get());
    }

    @Test
    public void testNonFatal_bitransformerWithConsumer()
    {
        var probeSink = new AtomicInteger(0);
        var probeConsumer = new AtomicInteger(0);
        var nfPipe0 = Flow.from(() -> 1);
        var nfPipe1 = Flow
            .from(() -> 1)
            .join(nfPipe0, nonFatal((a, b) -> {
                throw new Exception();
            }, e -> probeConsumer.addAndGet(1)))
            .sink(i -> probeSink.addAndGet(1))
        ;

        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfPipe1).run());
        Assertions.assertEquals(0, probeSink.get());
        Assertions.assertEquals(1, probeConsumer.get());
    }

    @Test
    public void testNonFatal_loader()
    {
        var nfSink = Flow.from(() -> 1)
            .sink(nonFatal((Loader<Integer>) i -> {
                throw new Exception();
            }))
        ;

        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfSink).run());
    }

    @Test
    public void testNonFatal_loader_nonTriggered()
    {
        var nfSink = Flow.from(() -> 1)
            .sink(nonFatal(i -> {}))
        ;

        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfSink).run());
    }

    @Test
    public void testNonFatal_loaderWithConsumer()
    {
        var probeConsumer = new AtomicInteger(0);
        var nfSink = Flow.from(() -> 1)
            .sink(nonFatal((Loader<Integer>) i -> {
                throw new Exception();
            }, e -> probeConsumer.addAndGet(1)))
        ;

        Assertions.assertDoesNotThrow(() -> Flow.createPipeline(nfSink).run());
        Assertions.assertEquals(1, probeConsumer.get());
    }

    @Test
    public void testAdapter_pipe()
    {
        var flow = Flow.from(() -> List.of(1, 2, 3))
            .pipe(Flow.aggregate(i -> i + 1))
            .pipe(l -> l.stream().reduce(Integer::sum).orElseThrow())
            .collect()
        ;

        var output = Assertions.assertDoesNotThrow(() -> Flow.createPipeline(flow).run());
        Assertions.assertEquals(9, output.get(flow));
    }

    @Test
    void nodeLists_areReadOnly()
    {
        var source = Flow.from(() -> 1);
        var pipe = source.pipe(i -> i + 1);
        var join = source.join(pipe, Integer::sum);
        var sink = join.waitFor(pipe).sink(i -> {});

        Assertions.assertEquals(List.of(pipe, join), source.getDownstream());
        Assertions.assertEquals(List.of(pipe, join), source.getRequiredBy());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> source.getDownstream().add(sink));
        Assertions.assertThrows(UnsupportedOperationException.class, () -> source.getRequiredBy().clear());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> pipe.getRequirements().clear());
    }

    /* Neither side of a relation waits for the other: it is no requirement, and both know about it */
    @Test
    void testRelatedStreamsDontRequireEachOther()
    {
        var control = Flow.stream(() -> Next::<Integer>end);
        var stream = Flow.stream(() -> Next::<Integer>end).until(control, i -> i == 0);
        var joined = stream.join(Window.soFar(control), (i, latest) -> i + latest.orElse(0));
        var plain = stream.join(stream, Integer::sum);

        var signal = stream.getSignals().getFirst();
        Assertions.assertEquals(List.of(signal), stream.getRelated());
        Assertions.assertEquals(List.of(stream), signal.getRelated());
        Assertions.assertEquals(List.of(), stream.getRequirements());

        Assertions.assertEquals(Optional.of(Window.soFar(control)), joined.getLookup());
        Assertions.assertEquals(Optional.empty(), plain.getLookup());
        Assertions.assertEquals(List.of(stream), joined.getRequirements());
        Assertions.assertEquals(List.of(stream, control), joined.getUpstream());
        Assertions.assertEquals(List.of(control), joined.getRelated());
        Assertions.assertEquals(List.of(joined), control.getRelated());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> control.getRelated().clear());
    }

    @Test
    void testNonFatalLetsAnInterruptedActorStop()
    {
        var absorbed = new ArrayList<Exception>();

        Assertions.assertThrows(InterruptedException.class, () -> nonFatal((Extractor<Integer>) () -> { throw new InterruptedException(); }, absorbed::add).extract());
        Assertions.assertThrows(InterruptedException.class, () -> nonFatal((Transformer<Integer, Integer>) _ -> { throw new InterruptedException(); }, absorbed::add).transform(1));
        Assertions.assertThrows(InterruptedException.class, () -> nonFatal((BiTransformer<Integer, Integer, Integer>) (_, _) -> { throw new InterruptedException(); }, absorbed::add).transform(1, 2));
        Assertions.assertThrows(InterruptedException.class, () -> nonFatal((Loader<Integer>) _ -> { throw new InterruptedException(); }, absorbed::add).load(1));
        Assertions.assertEquals(List.of(), absorbed);
    }
}
