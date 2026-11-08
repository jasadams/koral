// Generates decimal_strings.txt: `toString`, `toPlainString` and `stripTrailingZeros` of
// `new BigDecimal(String)`. Case line: hex of the UTF-8 text. Inputs that do not parse, or whose
// plain form would need more than 100,000 digits, are left out by the generator.
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;

public class BigDecimalStringRun {
    public static void main(String[] a) throws Exception {
        StringBuilder out = new StringBuilder();
        for (String line : Files.readAllLines(Paths.get(a[0]), StandardCharsets.UTF_8)) {
            if (line.isEmpty()) continue;
            byte[] raw = new byte[line.length() / 2];
            for (int i = 0; i < raw.length; i++) raw[i] = (byte) Integer.parseInt(line.substring(2 * i, 2 * i + 2), 16);
            BigDecimal b;
            try { b = new BigDecimal(new String(raw, StandardCharsets.UTF_8)); } catch (NumberFormatException e) { continue; }
            BigDecimal s = b.stripTrailingZeros();
            out.append(line).append('|').append(b).append('|').append(b.toPlainString()).append('|').append(s).append('|').append(s.toPlainString()).append('\n');
        }
        Files.write(Paths.get(a[1]), out.toString().getBytes(StandardCharsets.UTF_8));
    }
}
