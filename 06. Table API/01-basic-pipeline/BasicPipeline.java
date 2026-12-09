package com.example.tableapi;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;

import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.ifThenElse;

/**
 * 06-01 Basic pipeline with the Table API: large transactions from Kafka to MongoDB.
 *   Input  (Kafka topic)       : ta01.txn               (transactions)
 *   Output (MongoDB collection): tapi.ta01_large_txn    (transactions of 1,000 or more, one document per txn_id)
 */
public class BasicPipeline {

    public static void main(String[] args) {
        // (1) The entry point of every Table API program. Settings that SQL sets with SET go into getConfig().
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        tEnv.getConfig().set("pipeline.name", "ta01-basic-pipeline");

        // (2) Source table: the same as CREATE TABLE txn (...) WITH ('connector' = 'kafka', ...), built in Java
        tEnv.createTemporaryTable("txn", TableDescriptor.forConnector("kafka")
                .schema(Schema.newBuilder()
                        .column("txn_id", DataTypes.STRING())
                        .column("acct_no", DataTypes.STRING())
                        .column("channel", DataTypes.STRING())
                        .column("amount", DataTypes.DECIMAL(17, 2))
                        .build())
                .option("topic", "ta01.txn")
                .option("properties.bootstrap.servers", "broker:9092")
                .option("properties.group.id", "ta01")
                .option("scan.startup.mode", "earliest-offset")
                .format("json")
                .build());

        // (3) Sink table: MongoDB, with txn_id as the primary key (= document _id, written as upsert)
        tEnv.createTemporaryTable("large_txn", TableDescriptor.forConnector("mongodb")
                .schema(Schema.newBuilder()
                        .column("txn_id", DataTypes.STRING().notNull())
                        .column("acct_no", DataTypes.STRING())
                        .column("channel", DataTypes.STRING())
                        .column("amount", DataTypes.DECIMAL(17, 2))
                        .column("amount_band", DataTypes.STRING())
                        .primaryKey("txn_id")
                        .build())
                .option("uri", "mongodb://mongo:27017")
                .option("database", "tapi")
                .option("collection", "ta01_large_txn")
                .build());

        // (4) The query, as method calls instead of SELECT ... FROM ... WHERE ...
        Table largeTxn = tEnv.from("txn")
                .filter($("amount").isGreaterOrEqual(1000))
                .select(
                        $("txn_id"),
                        $("acct_no"),
                        $("channel").upperCase().as("channel"),
                        $("amount"),
                        ifThenElse($("amount").isGreaterOrEqual(10000), "HIGH", "MEDIUM").as("amount_band"));

        // (5) Submit the job: the same as INSERT INTO large_txn SELECT ...
        largeTxn.executeInsert("large_txn");
    }
}
