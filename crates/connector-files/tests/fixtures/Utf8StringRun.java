// Generates utf8_string.txt with `new String(bytes, StandardCharsets.UTF_8)`.
// Case line: hex of the bytes (possibly empty); result: hex of the UTF-16BE units.
import java.nio.charset.StandardCharsets;
import java.nio.file.*;

public class Utf8StringRun {
    public static void main(String[] a) throws Exception {
        StringBuilder out = new StringBuilder();
        for (String line : Files.readAllLines(Paths.get(a[0]), StandardCharsets.UTF_8)) {
            String h = line.trim();
            byte[] b = new byte[h.length() / 2];
            for (int i = 0; i < b.length; i++) b[i] = (byte) Integer.parseInt(h.substring(2 * i, 2 * i + 2), 16);
            String s = new String(b, StandardCharsets.UTF_8);
            StringBuilder r = new StringBuilder();
            for (int i = 0; i < s.length(); i++) r.append(String.format("%04x", (int) s.charAt(i)));
            out.append(h).append('|').append(r).append('\n');
        }
        Files.write(Paths.get(a[1]), out.toString().getBytes(StandardCharsets.UTF_8));
    }
}
