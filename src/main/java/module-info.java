/**
 * Structures data-processing programs as a DAG of actors, compiled into a serial or a parallel runtime.
 * {@code com.noleme.flow.internal} holds the runtimes' shared core and is not exported.
 */
module com.noleme.flow
{
    requires org.slf4j;

    exports com.noleme.flow;
    exports com.noleme.flow.actor.accumulator;
    exports com.noleme.flow.actor.extractor;
    exports com.noleme.flow.actor.generator;
    exports com.noleme.flow.actor.loader;
    exports com.noleme.flow.actor.transformer;
    exports com.noleme.flow.annotation;
    exports com.noleme.flow.compiler;
    exports com.noleme.flow.interruption;
    exports com.noleme.flow.io.input;
    exports com.noleme.flow.io.output;
    exports com.noleme.flow.node;
    exports com.noleme.flow.slice;
    exports com.noleme.flow.stream;
    exports com.noleme.flow.impl.parallel;
    exports com.noleme.flow.impl.parallel.runtime.executor;
    exports com.noleme.flow.impl.pipeline;
    /* The return type of the deprecated RunException getHeap() methods */
    exports com.noleme.flow.impl.pipeline.runtime.heap;
}
