package lab.ds.core;

public final class ASCIIConsole {

    public static void printHeading(String heading) {
        System.out.printf("%s\n", heading);
        System.out.println(heading.replaceAll(".", "-"));
    }

    public static void printFields(String[] fields, String[] values) {
        for (int i = 0; i < fields.length; i++) {
            if (i > 0) {
                System.out.print(", ");
            }

            System.out.printf("%s: %s", fields[i], values[i]);
        }

        System.out.println();
    }

    public static void printField(String field, String value) {
        System.out.printf("%s: %s\n", field, value);
    }

}
