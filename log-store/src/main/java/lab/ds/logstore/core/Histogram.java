package lab.ds.logstore.core;

import static lab.ds.core.ASCIIConsole.printField;
import static lab.ds.core.ASCIIConsole.printFields;
import static lab.ds.core.ASCIIConsole.printHeading;

import java.text.MessageFormat;
import java.util.Arrays;
import java.util.TreeMap;
import java.util.stream.Collectors;

import lab.ds.core.ASCIITable;

public final class Histogram {

    private final String unit;

    private final double[] dataset;
    private final TreeMap<Long, Long> distributionMap;

    private double min = 0, max = 0;

    private int noOfBins;

    public Histogram(double[] data, String unit) {
        if (data == null) {
            throw new IllegalArgumentException("data cannot be null.");
        }

        if (unit == null || unit.isBlank()) {
            throw new IllegalArgumentException("unit cannot be blank.");
        }

        this.unit = unit;

        dataset = new double[data.length];
        distributionMap = new TreeMap<>();

        System.arraycopy(data, 0, dataset, 0, data.length);
        Arrays.sort(dataset);

        aggredateDistributions();
    }

    public double getP50() {
        return dataset[(dataset.length / 2)];
    }

    public double getP99() {
        return dataset[(int) (dataset.length * 0.99)];
    }

    public double getP999() {
        return dataset[(int) (dataset.length * 0.999)];
    }

    public double getPMax() {
        return dataset[dataset.length - 1];
    }

    public void printSummary() {
        System.out.println();

        printHeading("Shape");

        String items = Arrays.stream(dataset).mapToObj(String::valueOf).collect(Collectors.joining(", "));

        if (items.length() > 100) {
            items = items.substring(0, 50) + "..." + items.substring(items.length() - 50);
        }

        printField("Dataset", MessageFormat.format("[{0}]", items));
        printField("Size", String.format("%,d", dataset.length));
        printField("Min", String.format("%.1f", min));
        printField("Max", String.format("%.1f", max));
        printField("Range", String.format("%.1f", max - min));
        // printField("Bucket size", Long.toString(binSize));

        System.out.println();

        printHeading("Percentiles");
        printFields(new String[] { "p50", "p99", "p999", "pmax" }, new String[] { getP50() + " " + unit,
                getP99() + " " + unit, getP999() + " " + unit, getPMax() + " " + unit });

        System.out.println();

        String[][] buckets = new String[noOfBins][2];

        long rmin = 0, rmax = 0;

        for (int i = 0; i < noOfBins; i++) {
            rmin = (long) Math.pow(2, i - 1);
            rmax = (long) Math.pow(2, i);

            Long count = distributionMap.get(rmax);

            long fwidth = Math.max(2, Math.max((long) Math.ceil(log10(rmin)), (long) Math.ceil(log10(rmax))));

            buckets[i][0] = String.format(MessageFormat.format("[%0{0}d - %0{0}d]", fwidth), rmin, rmax);
            buckets[i][1] = (count != null ? count : 0) + "";
        }

        ASCIITable.print("Histogram", new String[] { "Bucket", "Frequency" }, new String[] { "ns", null }, buckets);

        System.out.println();
    }

    private void aggredateDistributions() {
        min = Arrays.stream(dataset).min().getAsDouble();
        max = Arrays.stream(dataset).max().getAsDouble();

        noOfBins = (int) log2(max) + 2;

        for (int i = 0; i < dataset.length; i++) {
            distributionMap.compute(getBinIndex(dataset[i]), (k, v) -> (v == null ? 1L : ++v));
        }
    }

    private double log2(double value) {
        return (Math.log(value) / Math.log(2));
    }

    private double log10(long value) {
        return (Math.log(value) / Math.log(10));
    }

    private long getBinIndex(double value) {
        return (long) Math.pow(2, Math.ceil(log2(value)));
    }

    public static void main(String[] args) {
        Histogram histogram = new Histogram(new double[] { 18, 3, 21, 1, 4, 8, 18, 7, 2, 18 }, "ms");
        histogram.printSummary();
    }

}
