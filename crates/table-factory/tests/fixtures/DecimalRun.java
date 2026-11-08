// Generates decimal.txt with the real Flink `DecimalData.fromBigDecimal` and
// `java.math.BigDecimal(String)`: java -cp flink-table-common-2.3.0.jar:... DecimalRun cases.txt out.txt
// Every case line is `hexinput|precision|scale` (input as UTF-8 hex).
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.flink.table.data.DecimalData;

public class DecimalRun {
    static String hex(String s) { StringBuilder b = new StringBuilder(); for (int i = 0; i < s.length(); i++) b.append(String.format("%04x", (int) s.charAt(i))); return b.toString(); }
    public static void main(String[] a) throws Exception {
        StringBuilder out = new StringBuilder();
        for (String line : Files.readAllLines(Paths.get(a[0]), StandardCharsets.UTF_8)) {
            if (line.isEmpty()) continue;
            String[] p = line.split("\\|");
            byte[] raw = new byte[p[0].length() / 2];
            for (int i = 0; i < raw.length; i++) raw[i] = (byte) Integer.parseInt(p[0].substring(2 * i, 2 * i + 2), 16);
            String s = new String(raw, StandardCharsets.UTF_8);
            int precision = Integer.parseInt(p[1]), scale = Integer.parseInt(p[2]);
            String r;
            try {
                BigDecimal bd = new BigDecimal(s);
                DecimalData d = DecimalData.fromBigDecimal(bd, precision, scale);
                r = d == null ? "NULL" : "D:" + d.toBigDecimal().unscaledValue() + ":" + d.scale() + ":" + d.precision();
            } catch (ArithmeticException e) {
                r = "ARITH:" + hex(String.valueOf(e.getMessage()));
            } catch (NumberFormatException e) {
                r = "NFE:" + (e.getMessage() == null ? "-" : hex(e.getMessage())) + ":" + (e.getCause() == null ? "-" : hex(e.getCause().getMessage()));
            }
            out.append(line).append('|').append(r).append('\n');
        }
        Files.write(Paths.get(a[1]), out.toString().getBytes(StandardCharsets.UTF_8));
    }
}
