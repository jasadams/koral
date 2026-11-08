// Generates unescape.txt with the real Apache Commons Text `StringEscapeUtils.unescapeJava`.
// Case line: hex of the UTF-16BE units of the input.
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import org.apache.commons.text.StringEscapeUtils;

public class UnescapeRun {
    static String hex(String s) { StringBuilder b = new StringBuilder(); for (int i = 0; i < s.length(); i++) b.append(String.format("%04x", (int) s.charAt(i))); return b.toString(); }
    static String unhex(String h) { StringBuilder b = new StringBuilder(); for (int i = 0; i + 3 < h.length() + 0; i += 4) b.append((char) Integer.parseInt(h.substring(i, i + 4), 16)); return b.toString(); }
    public static void main(String[] a) throws Exception {
        StringBuilder out = new StringBuilder();
        for (String line : Files.readAllLines(Paths.get(a[0]), StandardCharsets.UTF_8)) {
            String in = unhex(line.trim());
            String r;
            try { r = "OK:" + hex(StringEscapeUtils.unescapeJava(in)); }
            catch (Throwable t) { r = "ERR:" + t.getClass().getName() + ":" + hex(String.valueOf(t.getMessage())); }
            out.append(line.trim()).append('|').append(r).append('\n');
        }
        Files.write(Paths.get(a[1]), out.toString().getBytes(StandardCharsets.UTF_8));
    }
}
