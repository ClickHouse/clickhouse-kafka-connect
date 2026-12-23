package com.clickhouse.kafka.connect.util;

public class Mask {

    private static final String MASKED_PASSWORD = "********";

    // The output must not depend on the password: even its length helps an attacker.
    public static String passwordMask(String password) {
        return MASKED_PASSWORD;
    }
}
