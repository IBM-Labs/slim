package exp2.candidate;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.SimpleStreamFormat;
import org.apache.flink.connector.file.src.reader.StreamFormat;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.Path;
import org.apache.flink.formats.common.TimestampFormat;
import org.apache.flink.formats.json.JsonFormatOptions;
import org.apache.flink.formats.json.JsonParserRowDataDeserializationSchema;
import org.apache.flink.formats.json.JsonRowDataSerializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.util.CloseableIterator;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

public final class LocalY1Check {

    static final class Lines extends SimpleStreamFormat<RowData> {
        @Override
        public StreamFormat.Reader<RowData> createReader(Configuration config, FSDataInputStream stream) throws java.io.IOException {
            JsonParserRowDataDeserializationSchema d = Plumbing.deserializer();
            try {
                d.open(null);
            } catch (Exception e) {
                throw new java.io.IOException(e);
            }
            BufferedReader r = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8));
            return new StreamFormat.Reader<RowData>() {
                public RowData read() throws java.io.IOException {
                    String l = r.readLine();
                    return l == null ? null : d.deserialize(l.getBytes(StandardCharsets.UTF_8));
                }

                public void close() throws java.io.IOException {
                    r.close();
                }
            };
        }

        @Override
        public TypeInformation<RowData> getProducedType() {
            return InternalTypeInfo.of(Plumbing.EVENT_ROW);
        }
    }

    public static void main(String[] a) throws Exception {
        int files = new java.io.File(a[0]).list().length;
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(files);
        env.setMaxParallelism(Plumbing.MAX_PARALLELISM);
        FileSource<RowData> src = FileSource.forRecordStreamFormat(new Lines(), new Path(new java.io.File(a[0]).toURI())).build();
        WatermarkStrategy<RowData> wm = Plumbing.watermarks();
        DataStream<RowData> events = env.fromSource(src, wm, "events");
        JsonRowDataSerializationSchema json = new JsonRowDataSerializationSchema(Y1Job.OUT, TimestampFormat.SQL,
            JsonFormatOptions.MapNullKeyMode.FAIL, "null", false, false);
        json.open(null);
        long n = 0;
        java.util.Map<String, String> args = new java.util.HashMap<>();
        args.put("campaigns-conf", a[1]);
        boolean compiled = a.length > 3 && a[3].equals("--compiled");
        DataStream<RowData> rows = compiled ? Y1Plain.buildWith(events, CompiledA.map()) : Y1Plain.build(events, args);
        try (CloseableIterator<RowData> it = rows.executeAndCollect("local-y1");
             PrintWriter o = new PrintWriter(Files.newBufferedWriter(java.nio.file.Path.of(a[2])))) {
            while (it.hasNext()) {
                o.println(new String(json.serialize(it.next()), StandardCharsets.UTF_8));
                n++;
            }
        }
        System.out.println("LOCAL-Y1 (" + (compiled ? "table A compiled in" : "map read at run time") + ") " + n + " rows -> " + a[2]);
    }
}
