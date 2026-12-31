package com.atguigu;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

/**
 * Flink 版的 Hello World：单词计数（WordCount）
 *
 * 运行方式：
 *   1. IDEA 里直接右键 Run 'FlinkHelloWorld.main()'（本地会起一个 MiniCluster）
 *   2. 命令行：先 mvn compile，再 java -cp "target\classes;<依赖jar>" org.example.FlinkHelloWorld
 *
 * 控制台会看到每个单词出现的次数，日志里能看到作业状态 CREATED -> RUNNING -> FINISHED。
 */
public class FlinkHelloWorld {

    public static void main(String[] args) throws Exception {

        // 1. 创建执行环境：在 IDE 里跑会拿到本地执行环境（MiniCluster）
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 并行度设为 1，输出顺序更好观察
        env.setParallelism(1);

        // 2. 数据源：这里用内存集合模拟数据流
        DataStream<String> lines = env.fromElements(
                "Hello Flink",
                "Hello World",
                "Flink Hello World"
        );

        // 3. 切词 -> 变成 (word, 1)
        DataStream<Tuple2<String, Integer>> words = lines.flatMap(
                new FlatMapFunction<String, Tuple2<String, Integer>>() {
                    @Override
                    public void flatMap(String line, Collector<Tuple2<String, Integer>> out) {
                        for (String word : line.toLowerCase().split("\\s+")) {
                            if (!word.isEmpty()) {
                                out.collect(Tuple2.of(word, 1));
                            }
                        }
                    }
                });

        // 4. 按单词分组并累加次数
        DataStream<Tuple2<String, Integer>> counts = words
                .keyBy(new KeySelector<Tuple2<String, Integer>, String>() {
                    @Override
                    public String getKey(Tuple2<String, Integer> value) {
                        return value.f0;
                    }
                })
                .sum(1);

        // 5. 输出到控制台（打印时会带上并行实例编号前缀）
        counts.print("word-count");

        // 6. 触发执行：Flink 是懒执行的，不调用 execute 什么都不会跑
        env.execute("Flink Hello World");
    }
}
