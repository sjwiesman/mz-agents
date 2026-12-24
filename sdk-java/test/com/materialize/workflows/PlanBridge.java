package com.materialize.workflows;

import com.materialize.workflows.internal.NativeCore;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

/** A line of UTF-8 JSON in each direction. Used by the cross-language planning fixtures. */
public final class PlanBridge {
    private PlanBridge() {}

    public static void main(String[] args) throws Exception {
        var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        for (String line; (line = input.readLine()) != null; ) {
            System.out.write(NativeCore.plan(line.getBytes(StandardCharsets.UTF_8)));
            System.out.write('\n');
            System.out.flush();
        }
    }
}
