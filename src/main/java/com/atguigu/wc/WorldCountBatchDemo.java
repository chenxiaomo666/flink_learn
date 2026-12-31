package com.atguigu.wc;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.operators.AggregateOperator;
import org.apache.flink.api.java.operators.DataSource;
import org.apache.flink.api.java.operators.FlatMapOperator;
import org.apache.flink.api.java.operators.UnsortedGrouping;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;

// 这是基于DataSet来实现的。
public class WorldCountBatchDemo {
    public static void main(String[] args) throws Exception {
        // 1、创建执行环境
        ExecutionEnvironment env = ExecutionEnvironment.getExecutionEnvironment();

        // 2、读取数据：从文件中读取
        DataSource<String> lineDS = env.readTextFile("input/word.txt");

        // 3、切分、转换（word , 1），这里flatMap入参是一个类，定义flatMap，对里面的每一个元素，做什么操作
        FlatMapOperator<String, Tuple2<String, Integer>> wordAndOne = lineDS.flatMap(new FlatMapFunction<String, Tuple2<String, Integer>>() {
            @Override
            public void flatMap(String value, Collector<Tuple2<String, Integer>> collector) throws Exception {
                // 3.1 按照空格切分单词
                String[] words = value.split(" ");
                // 3.2 将单词转为（word, 1）格式
                for (String word : words) {
                    Tuple2<String, Integer> wordTuple2 = Tuple2.of(word, 1);
                    // 3.3 使用采集器，Collector向下游发送
                    collector.collect(wordTuple2);
                }
            }
        });

        // 4、按照word分组，这里groupBy是分组，按照什么进行分组，通常对象要求是kv，按照索引来进行分组
        UnsortedGrouping<Tuple2<String, Integer>> wordAndOneGroupBy = wordAndOne.groupBy(0);

        // 5、各分组内聚合，聚合也是按照分组之后的元素的位置，比如，二元组，value通常是1(位置)，如果三元或者更多，可以选择不同的聚合
        AggregateOperator<Tuple2<String, Integer>> sum = wordAndOneGroupBy.sum(1);

        // 6、输出
        sum.print();
    }
}
