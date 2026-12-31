### 1、flink背景

特点

* 高吞吐和低延迟
* 结果的准确性：flink提供了事件时间（event-time）和处理时间（processing-time）语义。对于乱序事件流，事件时间语义仍然能提供一致且准确的结果。
* 精准一次的状态一致性保证
* 可以链接到最常用的存储系统：Kafka，Hive，JDBC，HDFS
* 高可用

Flink vs SparkStreaming

* spark以批处理为根本，Flink以流处理为根本。
* 数据模型：spark采用RDD模型，Spark Streaming是一组组小批的RDD集合；Flink基本数据模型是数据流，以及事件（Event）序列
* 运行架构：Spark是批计算，将DAG划分为不同的stage，一个完成之后才可以计算下一个。Flink是标准的流执行模式，一个事件在一个节点处理完后可以直接发往下一个节点进行处理。