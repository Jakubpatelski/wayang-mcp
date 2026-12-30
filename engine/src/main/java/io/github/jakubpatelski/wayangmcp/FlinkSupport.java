/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.jakubpatelski.wayangmcp;

import org.apache.flink.api.common.functions.JoinFunction;
import org.apache.flink.api.common.operators.base.JoinOperatorBase.JoinHint;
import org.apache.flink.api.java.DataSet;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.operators.JoinOperator;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.core.mapping.Mapping;
import org.apache.wayang.core.mapping.OperatorPattern;
import org.apache.wayang.core.mapping.PlanTransformation;
import org.apache.wayang.core.mapping.ReplacementSubplanFactory;
import org.apache.wayang.core.mapping.SubplanPattern;
import org.apache.wayang.core.optimizer.OptimizationContext;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.core.plan.wayangplan.OperatorBase;
import org.apache.wayang.core.platform.ChannelInstance;
import org.apache.wayang.core.platform.lineage.ExecutionLineageNode;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.core.util.Tuple;
import org.apache.wayang.flink.channels.DataSetChannel;
import org.apache.wayang.flink.execution.FlinkExecutor;
import org.apache.wayang.flink.mapping.JoinMapping;
import org.apache.wayang.flink.mapping.LocalCallbackSinkMapping;
import org.apache.wayang.flink.operators.FlinkJoinOperator;
import org.apache.wayang.flink.operators.FlinkLocalCallbackSink;
import org.apache.wayang.flink.platform.FlinkPlatform;
import org.apache.wayang.flink.plugin.FlinkBasicPlugin;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;

/**
 * Wayang's Flink plugin with two parts replaced, because they do not work for us in Wayang 1.2.0:
 * <ul>
 * <li>The last step, which hands the result to us. Wayang's version hides errors, so a crashed query would look like an
 * answer without rows, and it makes Wayang start the finished Flink job a second time, which fails. (The second problem
 * is already fixed in newer Wayang source.)</li>
 * <li>The join. Flink keeps one side in memory and has to guess which; with a million employees it took the employees
 * and gave up. We know the answer: the lookup dataset, whose keys are unique.</li>
 * </ul>
 */
final class FlinkSupport extends FlinkBasicPlugin {

    @Override
    public Collection<Mapping> getMappings() {
        List<Mapping> mappings = new ArrayList<>(super.getMappings());
        mappings.removeIf(m -> m instanceof LocalCallbackSinkMapping || m instanceof JoinMapping);
        mappings.add(() -> replace(new LocalCallbackSink<>(x -> { }, DataSetType.none()), ResultSink::new));
        mappings.add(() -> replace(new JoinOperator<>(null, null, DataSetType.none(), DataSetType.none()), LookupJoinOperator::new));
        return mappings;
    }

    /** Tells Wayang: to run an operator like this example on Flink, use ours. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static <T extends Operator> Collection<PlanTransformation> replace(T example, Function<T, OperatorBase> ours) {
        return Collections.singleton(new PlanTransformation(
                SubplanPattern.createSingleton(new OperatorPattern("operator", example, false)),
                new ReplacementSubplanFactory.OfSingleOperators<T>((found, epoch) -> ours.apply(found).at(epoch)),
                FlinkPlatform.getInstance()));
    }

    /** Joins the main rows (first input) to a lookup dataset (second input), see {@link Planner}. */
    private static class LookupJoinOperator extends FlinkJoinOperator<Record, Record, String> {
        @SuppressWarnings("unchecked")
        LookupJoinOperator(JoinOperator<?, ?, ?> that) {
            super((JoinOperator<Record, Record, String>) that);
        }

        @Override
        public Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
                ChannelInstance[] inputs, ChannelInstance[] outputs, FlinkExecutor executor,
                OptimizationContext.OperatorContext context) {
            DataSet<Record> rows = ((DataSetChannel.Instance) inputs[0]).provideDataSet();
            DataSet<Record> lookup = ((DataSetChannel.Instance) inputs[1]).provideDataSet();
            DataSet<Tuple2<Record, Record>> joined = rows
                    .join(lookup, JoinHint.BROADCAST_HASH_SECOND) // give every worker the whole lookup
                    .where(executor.getCompiler().compileKeySelector(this.keyDescriptor0))
                    .equalTo(executor.getCompiler().compileKeySelector(this.keyDescriptor1))
                    .with(new JoinFunction<Record, Record, Tuple2<Record, Record>>() {
                        @Override
                        public Tuple2<Record, Record> join(Record row, Record match) {
                            return new Tuple2<>(row, match);
                        }
                    });
            ((DataSetChannel.Instance) outputs[0]).accept(joined, executor);
            return ExecutionOperator.modelLazyExecution(inputs, outputs, context);
        }

        @Override
        protected ExecutionOperator createCopy() {
            return new LookupJoinOperator(this);
        }
    }

    /** Collects the result, whatever its type. */
    private static class ResultSink extends FlinkLocalCallbackSink<Serializable> {
        @SuppressWarnings("unchecked")
        ResultSink(LocalCallbackSink<?> that) {
            super((LocalCallbackSink<Serializable>) that);
        }

        @Override
        public Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
                ChannelInstance[] inputs, ChannelInstance[] outputs, FlinkExecutor executor,
                OptimizationContext.OperatorContext context) {
            try {
                // collect() runs the whole Flink job and waits for it.
                this.collector.addAll(((DataSetChannel.Instance) inputs[0]).<Serializable>provideDataSet().collect());
            } catch (Exception e) {
                throw new IllegalStateException("The Flink job failed.", e);
            }
            // "Lazy" keeps Wayang from starting the job again. It only matters for Wayang's own cost statistics.
            return ExecutionOperator.modelLazyExecution(inputs, outputs, context);
        }

        @Override
        protected ExecutionOperator createCopy() {
            return new ResultSink(this);
        }
    }
}
