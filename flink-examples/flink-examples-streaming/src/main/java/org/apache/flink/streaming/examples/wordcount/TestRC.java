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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * .
 */
public class TestRC {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(1000000, Time.of(10, TimeUnit.SECONDS)));

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setProperty("security.protocol", "SASL_SSL")
                // SSL configurations
                // Configure the path of truststore (CA) provided by the server
                .setProperty("ssl.truststore.location", "/path/to/kafka.client.truststore.jks")
                .setProperty("ssl.truststore.password", "test1234")
                // Configure the path of keystore (private key) if client authentication is required
                .setProperty("ssl.keystore.location", "/path/to/kafka.client.keystore.jks")
                .setProperty("ssl.keystore.password", "test1234")
                // SASL configurations
                // Set SASL mechanism as SCRAM-SHA-256
                .setProperty("sasl.mechanism", "SCRAM-SHA-256")
                // Set JAAS configurations
                .setProperty("sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"username\" password=\"password\";")
                .setBootstrapServers("http://localhost:3456")
                .setTopics("input-topic")
                .setGroupId("my-group")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        List<SingleOutputStreamOperator<String>> sources = IntStream.range(0, 1)
                .mapToObj(i -> env
                        .fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source " + i).uid("source-" + i)
                        .keyBy(s -> s.charAt(0))
                        .map(s -> s))
                .collect(Collectors.toList());

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source").uid("source")
                .keyBy(s -> s.charAt(0))
                .union(sources.toArray(new SingleOutputStreamOperator[] {}))
                .print();

        env.execute("test job");
    }
}
