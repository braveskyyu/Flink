package com.example.udf;

import org.apache.flink.table.functions.ScalarFunction;

/**
 * Scalar UDF: masks all but the last N characters of a value.
 *
 *   MASK_ACCOUNT('1234567890', 4)  ->  '******7890'
 *   MASK_ACCOUNT('AB', 4)          ->  'AB'          (shorter than N: unchanged)
 *   MASK_ACCOUNT(NULL, 4)          ->  NULL
 *
 * Flink calls a public method named "eval"; its parameter and return types define the SQL signature.
 */
public class MaskAccount extends ScalarFunction {

    public String eval(String value, Integer visible) {
        if (value == null) {
            return null;
        }
        int keep = (visible == null) ? 0 : Math.max(0, visible);
        if (value.length() <= keep) {
            return value;
        }
        int masked = value.length() - keep;
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < masked; i++) {
            sb.append('*');
        }
        sb.append(value, masked, value.length());
        return sb.toString();
    }
}
