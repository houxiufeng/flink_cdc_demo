package com.fitz;

import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class FlinkCdcToDorisSQLDemo {

    public static void main(String[] args) throws Exception {
        // 1️⃣ Flink 环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 🔥 必须启用 Checkpoint
        env.enableCheckpointing(5000); // 每 5 秒一个 checkpoint
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);

        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        // 2️⃣ MySQL CDC 源表
        tEnv.executeSql(
                "CREATE TABLE mysql_user_info ( " +
                        " id INT, " +
                        " name STRING, " +
                        " age INT, " +
                        " PRIMARY KEY (id) NOT ENFORCED " +
                        ") WITH ( " +
                        " 'connector' = 'mysql-cdc', " +
                        " 'hostname' = '221.216.138.161', " +
                        " 'port' = '3306', " +
                        " 'username' = 'flinkuser', " +
                        " 'password' = 'flinkpw', " +
                        " 'server-time-zone' = 'UTC', " +
                        " 'database-name' = 'demo_cdc', " +
                        " 'table-name' = 'user_info', " +
                        " 'scan.startup.mode' = 'initial' " + // 先读存量再读增量
                        ")"
        );

//        // 在创建 Doris 表之前添加
//        tEnv.executeSql(
//                "CREATE TABLE print_sink ( " +
//                        " id INT, " +
//                        " name STRING, " +
//                        " age INT " +
//                        ") WITH ( " +
//                        " 'connector' = 'print' " +
//                        ")"
//        );
//
//        // 先测试打印，看是否有输出
//        tEnv.executeSql("INSERT INTO print_sink SELECT * FROM mysql_user_info");

        // 3️⃣ Doris 目标表（修改重点）
        tEnv.executeSql(
                "CREATE TABLE doris_user_info ( " +
                        " id INT, " +
                        " name STRING, " +
                        " age INT, " +
                        " PRIMARY KEY (id) NOT ENFORCED " +
                        ") WITH ( " +
                        " 'connector' = 'doris', " +
                        //这里改为宿主机访问 FE 的 IP 和 8030 端口
                        " 'fenodes' = '221.216.138.161:8030', " +
                        " 'benodes' = '221.216.138.161:8040', " +  // 显式指定 BE 地址
                        " 'table.identifier' = 'test_db.user_info', " +
                        " 'username' = 'root', " +
                        " 'password' = '', " +
                        " 'sink.label-prefix' = 'flink_cdc_doris', " +
                        " 'sink.properties.format' = 'json', " +
                        " 'sink.properties.read_json_by_line' = 'true', " +
                        " 'sink.enable-2pc' = 'false', " +
                        " 'sink.buffer-flush.max-rows' = '100', " + // 降低批次大小
                        " 'sink.buffer-flush.interval' = '1s', " + // 1 秒刷新一次
                        " 'sink.max-retries' = '3' " + // 增加重试次数
                        ")"
        );

        // 4️⃣ 执行实时同步
        TableResult result = tEnv.executeSql("INSERT INTO doris_user_info SELECT * FROM mysql_user_info");
        // 打印任务状态
        System.out.println("Job Status: " + result.getJobClient().get().getJobStatus().get());
    }
}