/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.examples.wordcount;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.Date;

/**
 * .
 */
public class WindowReduceTest2 {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

//     使用fromElement数据源
        DataStreamSource<Event2> streamSource = env.fromElements(
                new Event2("Alice", "./home", "2023-02-04 17:10:11"),
                new Event2("Bob", "./cart", "2023-02-04 17:10:12"),
                new Event2("Alice", "./home", "2023-02-04 17:10:13"),
                new Event2("Alice", "./home", "2023-02-04 17:10:15"),
                new Event2("Cary", "./home", "2023-02-04 17:10:16"),
                new Event2("Cary", "./home", "2023-02-04 17:10:16")
        );

//        env.setParallelism(1);

        // 使用Kafka数据源
//        JsonDeserializationSchema<Event2> jsonFormat = new JsonDeserializationSchema<>(Event2.class);
//        KafkaSource<Event2> source = KafkaSource.<Event2>builder()
//                .setBootstrapServers("10.37.7.64:9092")
//                .setTopics("huwh-test")
//                .setGroupId("my-group")
//                .setStartingOffsets(OffsetsInitializer.latest())
//                .setValueOnlyDeserializer(jsonFormat)
//                .build();
//        DataStreamSource<Event2> kafkaSource = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source");
//        kafkaSource.print();

        // 生成watermark，从数据中提取时间作为事件时间
        SingleOutputStreamOperator<Event2> watermarkedStream = streamSource.assignTimestampsAndWatermarks(WatermarkStrategy.<Event2>forBoundedOutOfOrderness(Duration.ZERO)
                .withTimestampAssigner(new SerializableTimestampAssigner<Event2>() {
                    @Override
                    public long extractTimestamp(Event2 element, long recordTimestamp) {
                        SimpleDateFormat simpleDateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
                        Date date = null;
                        try {
                            date = simpleDateFormat.parse(element.getTime());
                        } catch (ParseException e) {
                            throw new RuntimeException(e);
                        }
                        long time = date.getTime();
                        System.out.println(time);
                        return time;
                    }
                }).withIdleness(Duration.ofSeconds(5)));
        // 窗口聚合
        watermarkedStream.map(new MapFunction<Event2, Tuple2<String, Long>>() {
                    @Override
                    public Tuple2<String, Long> map(Event2 value) throws Exception {
                        // 将数据转换成二元组，方便计算
                        return Tuple2.of(value.getUser(), 1L);
                    }
                })
                .keyBy(r -> r.f0)
                // 设置滚动事件时间窗口
                .window(TumblingEventTimeWindows.of(Time.seconds(5)))
                .reduce(new ReduceFunction<Tuple2<String, Long>>() {
                    @Override
                    public Tuple2<String, Long> reduce(Tuple2<String, Long> value1, Tuple2<String, Long> value2) throws Exception {
                        // 定义累加规则，窗口闭合时，向下游发送累加结果
                        return Tuple2.of(value1.f0, value1.f1 + value2.f1);
                    }
                })
                .print("Aggregated stream");
        env.execute();
    }
}

