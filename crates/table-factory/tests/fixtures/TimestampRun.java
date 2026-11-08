// Generates timestamp.txt with `LocalDateTime.of` and the real Flink
// `TimestampData.fromLocalDateTime`. Case line: year|month|day|hour|minute|second|nano.
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import org.apache.flink.table.data.TimestampData;

public class TimestampRun {
    public static void main(String[] a) throws Exception {
        StringBuilder out = new StringBuilder();
        for (String line : Files.readAllLines(Paths.get(a[0]), StandardCharsets.UTF_8)) {
            if (line.isEmpty()) continue;
            String[] p = line.split("\\|");
            String r;
            try {
                LocalDateTime t = LocalDateTime.of(Integer.parseInt(p[0]), Integer.parseInt(p[1]), Integer.parseInt(p[2]),
                        Integer.parseInt(p[3]), Integer.parseInt(p[4]), Integer.parseInt(p[5]), Integer.parseInt(p[6]));
                TimestampData d = TimestampData.fromLocalDateTime(t);
                r = d.getMillisecond() + "." + d.getNanoOfMillisecond();
            } catch (java.time.DateTimeException e) {
                r = "ERR";
            }
            out.append(line).append('|').append(r).append('\n');
        }
        Files.write(Paths.get(a[1]), out.toString().getBytes(StandardCharsets.UTF_8));
    }
}
