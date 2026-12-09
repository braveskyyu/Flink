package com.example.tableapi;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.Tumble;

import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.lit;

/**
 * 06-02 Aggregations with the Table API: a running total per account and hourly totals per channel, in one job.
 *   Input  (Kafka topic)        : ta02.txn                    (transactions; 1 partition)
 *   Output (MongoDB collections): tapi.ta02_account_totals    (one document per account, updated with every transaction)
 *                                 tapi.ta02_hourly_volume     (one document per channel per hour, written when the hour is complete)
 */
public class Aggregations {

    public static void main(String[] args) {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        tEnv.getConfig().set("pipeline.name", "ta02-aggregations");

        // (1) Source table with event time: the same as  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
        tEnv.createTemporaryTable("txn", TableDescriptor.forConnector("kafka")
                .schema(Schema.newBuilder()
                        .column("txn_id", DataTypes.STRING())
                        .column("acct_no", DataTypes.STRING())
                        .column("channel", DataTypes.STRING())
                        .column("amount", DataTypes.DECIMAL(17, 2))
                        .column("event_time", DataTypes.TIMESTAMP(3))
                        .watermark("event_time", "event_time - INTERVAL '5' SECOND")
                        .build())
                .option("topic", "ta02.txn")
                .option("properties.bootstrap.servers", "broker:9092")
                .option("properties.group.id", "ta02")
                .option("scan.startup.mode", "earliest-offset")
                .format("json")
                .build());

        tEnv.createTemporaryTable("account_totals", TableDescriptor.forConnector("mongodb")
                .schema(Schema.newBuilder()
                        .column("acct_no", DataTypes.STRING().notNull())
                        .column("txn_count", DataTypes.BIGINT())
                        .column("total_amount", DataTypes.DECIMAL(38, 2))
                        .primaryKey("acct_no")
                        .build())
                .option("uri", "mongodb://mongo:27017")
                .option("database", "tapi")
                .option("collection", "ta02_account_totals")
                .build());

        tEnv.createTemporaryTable("hourly_volume", TableDescriptor.forConnector("mongodb")
                .schema(Schema.newBuilder()
                        .column("channel", DataTypes.STRING().notNull())
                        .column("window_start", DataTypes.TIMESTAMP(3).notNull())
                        .column("window_end", DataTypes.TIMESTAMP(3))
                        .column("txn_count", DataTypes.BIGINT())
                        .column("total_amount", DataTypes.DECIMAL(38, 2))
                        .primaryKey("channel", "window_start")
                        .build())
                .option("uri", "mongodb://mongo:27017")
                .option("database", "tapi")
                .option("collection", "ta02_hourly_volume")
                .build());

        Table txn = tEnv.from("txn");

        // (2) Running total per account: the same as  SELECT acct_no, COUNT(*), SUM(amount) FROM txn GROUP BY acct_no
        Table accountTotals = txn
                .groupBy($("acct_no"))
                .select(
                        $("acct_no"),
                        $("txn_id").count().as("txn_count"),
                        $("amount").sum().as("total_amount"));

        // (3) Hourly totals per channel: a 1-hour tumbling window on event_time, named w,
        //     the same as  TABLE(TUMBLE(TABLE txn, DESCRIPTOR(event_time), INTERVAL '1' HOUR)) ... GROUP BY channel, window_start, window_end
        Table hourlyVolume = txn
                .window(Tumble.over(lit(1).hours()).on($("event_time")).as("w"))
                .groupBy($("channel"), $("w"))
                .select(
                        $("channel"),
                        $("w").start().as("window_start"),
                        $("w").end().as("window_end"),
                        $("txn_id").count().as("txn_count"),
                        $("amount").sum().as("total_amount"));

        // (4) Both INSERTs in one job that reads Kafka once: the same as  EXECUTE STATEMENT SET BEGIN ... END;
        StatementSet statements = tEnv.createStatementSet();
        statements.add(accountTotals.insertInto("account_totals"));
        statements.add(hourlyVolume.insertInto("hourly_volume"));
        statements.execute();
    }
}
