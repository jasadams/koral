// Generates format.txt with the real JDK/Flink/Jackson formatting code the CSV writer relies on.
// Case line: `kind|argument`: D (double bits, hex), F (float bits, hex), DATE (epoch day),
// TIME (millisecond of day as Flink's convertTime gets it), TS3 / TSL / TSS (`ms.nanoOfMilli`; TSS is `LocalDateTime.toString`),
// B (hex bytes). Result: the text, or `ERR:<class>:<hex message>`.
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.formats.common.TimeFormats;

public class FormatRun {
    static String hex(String s) { StringBuilder b = new StringBuilder(); for (int i = 0; i < s.length(); i++) b.append(String.format("%04x", (int) s.charAt(i))); return b.toString(); }
    public static void main(String[] a) throws Exception {
        StringBuilder out = new StringBuilder();
        for (String line : Files.readAllLines(Paths.get(a[0]), StandardCharsets.UTF_8)) {
            if (line.isEmpty()) continue;
            String[] p = line.split("\\|", -1);
            String r;
            try {
                switch (p[0]) {
                    case "D": r = Double.toString(Double.longBitsToDouble(Long.parseUnsignedLong(p[1], 16))); break;
                    case "F": r = Float.toString(Float.intBitsToFloat((int) Long.parseUnsignedLong(p[1], 16))); break;
                    case "DATE": r = java.time.format.DateTimeFormatter.ISO_LOCAL_DATE.format(LocalDate.ofEpochDay(Integer.parseInt(p[1]))); break;
                    case "TIME": r = java.time.format.DateTimeFormatter.ISO_LOCAL_TIME.format(LocalTime.ofNanoOfDay(Integer.parseInt(p[1]) * 1000_000L)); break;
                    case "TSS": { String[] q = p[1].split("\\."); r = TimestampData.fromEpochMillis(Long.parseLong(q[0]), Integer.parseInt(q[1])).toLocalDateTime().toString(); break; }
                    case "TS3": case "TSL": {
                        String[] q = p[1].split("\\.");
                        TimestampData t = TimestampData.fromEpochMillis(Long.parseLong(q[0]), Integer.parseInt(q[1]));
                        r = (p[0].equals("TS3") ? TimeFormats.SQL_TIMESTAMP_FORMAT : TimeFormats.SQL_TIMESTAMP_WITH_LOCAL_TIMEZONE_FORMAT).format(t.toLocalDateTime());
                        break;
                    }
                    case "B": {
                        byte[] b = new byte[p[1].length() / 2];
                        for (int i = 0; i < b.length; i++) b[i] = (byte) Integer.parseInt(p[1].substring(2 * i, 2 * i + 2), 16);
                        r = com.fasterxml.jackson.core.Base64Variants.getDefaultVariant().encode(b); break;
                    }
                    default: throw new IllegalArgumentException(p[0]);
                }
            } catch (Throwable t) {
                r = "ERR:" + t.getClass().getName() + ":" + hex(String.valueOf(t.getMessage()));
            }
            out.append(line).append('|').append(r).append('\n');
        }
        Files.write(Paths.get(a[1]), out.toString().getBytes(StandardCharsets.UTF_8));
    }
}
