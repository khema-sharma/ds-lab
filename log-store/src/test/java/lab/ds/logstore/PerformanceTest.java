package lab.ds.logstore;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import lab.ds.logstore.core.Histogram;

public class PerformanceTest {
    
    @Test
    public void acceptsQuorumReadLatencySLO() throws IOException, StoreInitializationException {
        int samplesize = 100000;

        double[] latencies = new double[samplesize];

        try (AppendOnlyLogStoreClient client = new AppendOnlyLogStoreClient(3)) {
            // Populate records
            for (int i = 0; i < samplesize; i++) {
                client.put("key-" + i, "value-" + i);
            }

            // Wramup CPU
            for (int i = 0; i < samplesize; i++) {
                client.get("key-1");
            }

            for (int i = 0; i < samplesize; i++) {
                long start = System.nanoTime();

                client.get("key-1");

                latencies[i] = (System.nanoTime() - start);
            }
        }

        System.out.println("Quorum read latency distribution:");
        System.out.println("=================================");

        Histogram readHistogram = new Histogram(latencies, "ns");
        readHistogram.printSummary();

        var max = 50;
        var actual = TimeUnit.NANOSECONDS.toMillis((long) readHistogram.getP99());

        assertTrue(actual < max, "Expected the p99th time to be <= " + max + " milliseconds, but was " + actual + " milliseconds.");
    }

    @Test
    public void acceptsQuorumWriteLatencySLO() throws IOException, StoreInitializationException {
        int samplesize = 100000;

        double[] latencies = new double[samplesize];

        try (AppendOnlyLogStoreClient client = new AppendOnlyLogStoreClient(3)) {
            // Populate records
            for (int i = 0; i < samplesize; i++) {
                client.put("key-" + i, "value-" + i);
            }

            // Wramup CPU
            for (int i = 0; i < samplesize; i++) {
                client.get("key-" + i);
            }

            for (int i = 0; i < samplesize; i++) {
                long start = System.nanoTime();

                client.put("key-" + i, "value-" + i);

                latencies[i] = (System.nanoTime() - start);
            }
        }

        System.out.println("Quorum write latency distribution:");
        System.out.println("==================================");

        Histogram writeHistogram = new Histogram(latencies, "ns");
        writeHistogram.printSummary();

        var max = 150;
        var actual = TimeUnit.NANOSECONDS.toMillis((long) writeHistogram.getP99());

        assertTrue(actual <= max, "Expected the p99th time to be <= " + max + " milliseconds, but was " + actual + " milliseconds.");
    }

}
