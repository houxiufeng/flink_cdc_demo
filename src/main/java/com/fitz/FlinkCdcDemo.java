package com.fitz;


import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class FlinkCdcDemo {
    public static void main(String[] args) throws Exception {

        // 1. 创建 Flink 执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 设置并行度为1，方便观察输出顺序
        env.setParallelism(1);

        // 2. 创建 MySQL CDC Source
        MySqlSource<String> mySqlSource = MySqlSource.<String>builder()
                // 数据库连接信息
                .hostname("www.220910.xyz")
                .port(3306)
                .databaseList("demo_cdc","demo_cdc_1") // 监控的数据库
                .tableList("demo_cdc.user_info","demo_cdc_1.user_info_1") // 监控的表，格式: 数据库.表名
                .username("flinkuser")
                .password("flinkpw")
                .serverTimeZone("UTC") // Set the server time zone here

                // 启动模式配置
                .startupOptions(StartupOptions.initial()) // initial: 先全量再增量
                // .startupOptions(StartupOptions.latest()) // latest: 只读增量

                // 数据反序列化为 JSON 字符串
                .deserializer(new JsonDebeziumDeserializationSchema())

                .build();


        // 3. 添加 Source 到流处理环境
        env.fromSource(mySqlSource, WatermarkStrategy.noWatermarks(), "MySQL CDC Source")
                // 4. 打印捕获的变更数据
                .print();

        // 5. 执行任务
        env.execute("Flink CDC MySQL Demo");
    }
}