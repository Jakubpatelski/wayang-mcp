/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.core.mapping.Mapping;
import org.apache.wayang.core.mapping.OperatorPattern;
import org.apache.wayang.core.mapping.PlanTransformation;
import org.apache.wayang.core.mapping.ReplacementSubplanFactory;
import org.apache.wayang.core.mapping.SubplanPattern;
import org.apache.wayang.core.optimizer.OptimizationContext;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.platform.ChannelInstance;
import org.apache.wayang.core.platform.lineage.ExecutionLineageNode;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.core.util.Tuple;
import org.apache.wayang.flink.channels.DataSetChannel;
import org.apache.wayang.flink.execution.FlinkExecutor;
import org.apache.wayang.flink.mapping.LocalCallbackSinkMapping;
import org.apache.wayang.flink.operators.FlinkLocalCallbackSink;
import org.apache.wayang.flink.platform.FlinkPlatform;
import org.apache.wayang.flink.plugin.FlinkBasicPlugin;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

/**
 * Wayang's Flink plugin with one part replaced: the last step, which hands the result to us. In Wayang 1.2.0 that step
 * hides errors, so a crashed query would look like an answer without rows, and it makes Wayang start the finished Flink
 * job a second time, which fails. Newer Wayang source has already fixed the second problem.
 */
final class FlinkSupport extends FlinkBasicPlugin {

    @Override
    public Collection<Mapping> getMappings() {
        List<Mapping> mappings = new ArrayList<>(super.getMappings());
        mappings.removeIf(m -> m instanceof LocalCallbackSinkMapping);
        mappings.add(new SinkMapping());
        return mappings;
    }

    /** Tells Wayang to use {@link Sink} wherever a plan collects its result on Flink. */
    private static class SinkMapping implements Mapping {
        @Override
        @SuppressWarnings({"unchecked", "rawtypes"})
        public Collection<PlanTransformation> getTransformations() {
            LocalCallbackSink<?> any = new LocalCallbackSink<>((x) -> { }, DataSetType.none());
            return Collections.singleton(new PlanTransformation(
                    SubplanPattern.createSingleton(new OperatorPattern("sink", any, false)),
                    new ReplacementSubplanFactory.OfSingleOperators<LocalCallbackSink>(
                            (sink, epoch) -> new Sink(sink).at(epoch)),
                    FlinkPlatform.getInstance()));
        }
    }

    private static class Sink extends FlinkLocalCallbackSink<Group> {
        Sink(LocalCallbackSink<Group> that) {
            super(that);
        }

        @Override
        public Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
                ChannelInstance[] inputs, ChannelInstance[] outputs, FlinkExecutor executor,
                OptimizationContext.OperatorContext context) {
            try {
                // collect() runs the whole Flink job and waits for it.
                this.collector.addAll(((DataSetChannel.Instance) inputs[0]).<Group>provideDataSet().collect());
            } catch (Exception e) {
                throw new IllegalStateException("The Flink job failed.", e);
            }
            // "Lazy" keeps Wayang from starting the job again. It only matters for Wayang's own cost statistics.
            return ExecutionOperator.modelLazyExecution(inputs, outputs, context);
        }

        @Override
        protected ExecutionOperator createCopy() {
            return new Sink(this);
        }
    }
}
