// Shows that the row number Jackson reports after a CR LF inside a quoted field depends on the
// size of the thread-local recycled text buffer, i.e. on which documents the thread parsed
// before. Prints, for each prefix length K, the line of the error in a document
//   "aaaa...(K)\r\nbb"x\n
// parsed (1) on a fresh thread and (2) after the same thread parsed one large value.
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import java.nio.charset.StandardCharsets;

public class RecyclerProbe {
    static int line(int k) {
        String doc = "\"" + "a".repeat(k) + "\r\nbb\"x\n";
        CsvSchema schema = CsvSchema.builder().addColumn("c").build();
        try {
            new CsvMapper().readerFor(JsonNode.class).with(schema).readValue(doc.getBytes(StandardCharsets.UTF_8));
            return -1;
        } catch (JsonProcessingException e) {
            return e.getLocation().getLineNr();
        } catch (Exception e) {
            return -2;
        }
    }

    public static void main(String[] a) throws Exception {
        int[] ks = {199, 65535};
        for (int k : ks) {
            int[] fresh = new int[1], warm = new int[1];
            Thread t1 = new Thread(() -> fresh[0] = line(k));
            t1.start(); t1.join();
            Thread t2 = new Thread(() -> {
                try { // one large value grows the recycled text buffer of this thread
                    new CsvMapper().readerFor(JsonNode.class).with(CsvSchema.builder().addColumn("c").build())
                        .readValue(("\"" + "z".repeat(200000) + "\"\n").getBytes(StandardCharsets.UTF_8));
                } catch (Exception e) { throw new RuntimeException(e); }
                warm[0] = line(k);
            });
            t2.start(); t2.join();
            System.out.println("K=" + k + " error line on a fresh thread: " + fresh[0] + "; after the thread parsed one 200000-char value: " + warm[0]);
        }
    }
}
