import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

public class Produce {
  public static void main(String[] a) throws Exception {
    Properties p = new Properties();
    p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    p.put(ProducerConfig.ACKS_CONFIG, "all"); p.put(ProducerConfig.LINGER_MS_CONFIG, "20");
    try (KafkaProducer<byte[], byte[]> pr = new KafkaProducer<>(p, new ByteArraySerializer(), new ByteArraySerializer());
         BufferedReader r = new BufferedReader(new FileReader(a[0], StandardCharsets.UTF_8), 1 << 20)) {
      String l; long n = 0;
      while ((l = r.readLine()) != null) {
        int t = l.indexOf('\t');
        pr.send(new ProducerRecord<>(a[1], Integer.parseInt(l.substring(0, t)), null, l.substring(t + 1).getBytes(StandardCharsets.UTF_8)));
        n++;
      }
      pr.flush(); System.out.println(n + " records -> " + a[1]);
    }
  }
}
