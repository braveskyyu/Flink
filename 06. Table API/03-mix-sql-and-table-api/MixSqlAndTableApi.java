package com.example.tableapi;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.functions.ScalarFunction;

import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.call;

/**
 * 06-03 Mixing SQL and the Table API in one program, with a Java function in the same file.
 *   Input  (Kafka topic)        : ta03.customer                 (customer records)
 *   Output (MongoDB collections): tapi.ta03_customer_masked     (retail and priority customers, account number masked)
 *                                 tapi.ta03_segment_count       (number of those customers per segment)
 */
public class MixSqlAndTableApi {

    /** Keeps the last 4 characters and replaces the rest with '*': "1234567890" becomes "******7890". */
    public static class MaskAccount extends ScalarFunction {
        public String eval(String value) {
            if (value == null || value.length() <= 4) {
                return value;
            }
            return "*".repeat(value.length() - 4) + value.substring(value.length() - 4);
        }
    }

    public static void main(String[] args) {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        tEnv.getConfig().set("pipeline.name", "ta03-mix-sql-and-table-api");

        // (1) Tables can also be created with plain SQL DDL from Java
        tEnv.executeSql(
                "CREATE TEMPORARY TABLE customer (" +
                "  customer_id STRING, name STRING, acct_no STRING, segment STRING" +
                ") WITH (" +
                "  'connector' = 'kafka', 'topic' = 'ta03.customer'," +
                "  'properties.bootstrap.servers' = 'broker:9092', 'properties.group.id' = 'ta03'," +
                "  'scan.startup.mode' = 'earliest-offset', 'format' = 'json')");

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE customer_masked (" +
                "  customer_id STRING, name STRING, acct_no_masked STRING, segment STRING," +
                "  PRIMARY KEY (customer_id) NOT ENFORCED" +
                ") WITH (" +
                "  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017'," +
                "  'database' = 'tapi', 'collection' = 'ta03_customer_masked')");

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE segment_count (" +
                "  segment STRING, customers BIGINT," +
                "  PRIMARY KEY (segment) NOT ENFORCED" +
                ") WITH (" +
                "  'connector' = 'mongodb', 'uri' = 'mongodb://mongo:27017'," +
                "  'database' = 'tapi', 'collection' = 'ta03_segment_count')");

        // (2) SQL -> Table: the result of a SQL query is a Table object
        Table retail = tEnv.sqlQuery(
                "SELECT customer_id, name, acct_no, segment FROM customer WHERE segment IN ('RETAIL', 'PRIORITY')");

        // (3) Table API on it, calling the Java function directly: no jar to build separately, no CREATE FUNCTION
        Table masked = retail.select(
                $("customer_id"),
                $("name"),
                call(MaskAccount.class, $("acct_no")).as("acct_no_masked"),
                $("segment"));

        // (4) Table -> SQL: register the Table as a view, then use it in SQL like any other table
        tEnv.createTemporaryView("masked_view", masked);
        Table segmentCount = tEnv.sqlQuery(
                "SELECT segment, COUNT(*) AS customers FROM masked_view GROUP BY segment");

        StatementSet statements = tEnv.createStatementSet();
        statements.add(masked.insertInto("customer_masked"));
        statements.add(segmentCount.insertInto("segment_count"));
        statements.execute();
    }
}
