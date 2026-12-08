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

        Histogram readHistogram = new Histogram(latencies, "ns");
        readHistogram.printSummary();

        assertTrue(() -> readHistogram.getP99() < TimeUnit.MICROSECONDS.toNanos(850));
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
                client.get("key-1");
            }

            for (int i = 0; i < samplesize; i++) {
                long start = System.nanoTime();

                client.put("key-" + i, "value-" + i);

                latencies[i] = (System.nanoTime() - start);
            }
        }

        Histogram writeHistogram = new Histogram(latencies, "ns");
        writeHistogram.printSummary();
        
        assertTrue(() -> writeHistogram.getP99() < TimeUnit.MICROSECONDS.toNanos(450));
    }

}
