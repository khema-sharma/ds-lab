package lab.ds.core;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

public final class ASCIITable {

    private final String title;
    private final String[] headers;
    private final String[] units;
    private final String[][] rows;

    public static void print(String title, String[] headers, String[] units, String[][] rows) {
        new ASCIITable(title, headers, units, rows).print();
    }

    public void print() {
        Map<Integer, Integer> columnWidth = new HashMap<>();

        AtomicInteger counter = new AtomicInteger();

        for (String header : headers) {
            int longestText = Stream.concat(Stream.of(header),
                    Arrays.stream(rows).flatMap(row -> Stream.of(row[counter.get()])))
                    .mapToInt(value -> value.length())
                    .max().getAsInt();
            columnWidth.put(counter.get(), longestText + 3 + getUnit(counter.get()).length());

            counter.incrementAndGet();
        }

        int tableWidth = (columnWidth.values().stream().reduce((i, a) -> i + a).get() + headers.length + 1);

        System.out.print("+" + "-".repeat(tableWidth - 2) + "+\n");
        System.out.print("|" + formatCell(title, tableWidth - 2) + "|\n");
        System.out.print("+" + "-".repeat(tableWidth - 2) + "+\n");

        for (int i = 0; i < headers.length; i++) {
            if (i == 0) {
                System.out.printf("|");
            }

            System.out.print(formatCell(headers[i], columnWidth.get(i)));

            System.out.printf("|");
        }

        System.out.println();
        System.out.print("+" + "-".repeat(tableWidth - 2) + "+\n");

        for (String[] row : rows) {
            int j = 0;

            for (String cell : row) {
                if (j == 0) {
                    cell +=   " " + getUnit(j);
                   System.out.printf("|");
                }

                System.out.print(formatCell(cell, columnWidth.get(j)));
                j++;

                System.out.printf("|");
            }

            System.out.println();
        }

        System.out.print("+" + "-".repeat(tableWidth - 2) + "+\n");
    }

    private ASCIITable(String title, String[] headers, String[] units, String[][] rows) {
        if (title == null || title.isBlank()) {
            throw new IllegalArgumentException("title cannot be blank.");
        }

        if (headers == null || headers.length <= 0) {
            throw new IllegalArgumentException("At least one header must be specified.");
        }

        if (units != null && units.length != headers.length) {
            throw new IllegalArgumentException("Size of units must be same as headers.");
        }

        if (rows != null && rows.length > 0 && rows[0].length != headers.length) {
            throw new IllegalArgumentException("Number of cell values in a row must be same as the number of headers.");
        }

        this.title = title.trim();
        
        this.headers = new String[headers.length];
        this.units = new String[units != null ? units.length : headers.length];
        this.rows = new String[rows.length][rows[0].length];
        
        System.arraycopy(headers, 0, this.headers, 0, headers.length);
        System.arraycopy(rows, 0, this.rows, 0, rows.length);

        if (units != null) {
            System.arraycopy(units, 0, this.units, 0, units.length);
        }
    }

    private String formatCell(String value, int cwidth) {
        int rpad = (cwidth - value.length()) / 2;
        return String.format("%-" + cwidth + "s", String.format("%" + (value.length() + rpad) + "s", value));
    }

    private String getUnit(int colindex) {
        String unit = units[colindex];
        return (unit != null ? unit : "");
    }

}
