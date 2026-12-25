// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import java.util.Map;

/**
 * YSB y1 (see y1.sql): views per campaign per 10-s tumbling event-time window.
 *
 * <p>Two stages: {@link PreAgg}, chained to the source, filters views, joins ad -> campaign against the static table
 * and pre-aggregates counts per (campaign, window) (Stage 3's count summary, a monoid), flushing partials before every
 * watermark, checkpoint barrier and at end of input; after keyBy(campaign_id), {@link WindowCount} merges the partials
 * in a heap table checkpointed through {@link OwnedState} and emits one row per campaign and window when the watermark
 * passes the window's end, dropping partials of windows that already fired (as Flink's windows do).
 */
public final class Y1Job {
    static final RowType OUT = Plumbing.row(
        new String[] {"campaign_id", "window_end", "cnt"},
        new LogicalType[] {Plumbing.varchar(), new TimestampType(3), new BigIntType()});

    /** The output key: none (append-only); a method, so that no static array is shared. */
    static String[] key() {
        return new String[0];
    }

    static final long SIZE = 10_000;

    public static void main(String[] args) throws Exception {
        Map<String, String> a = Plumbing.args(args);
        StreamExecutionEnvironment env = Plumbing.env();
        env.getConfig().enableObjectReuse();
        DataStream<RowData> events = Plumbing.events(env, a);

        TypeInformation<Tuple3<String, Long, Long>> partialType =
            TypeInformation.of(new TypeHint<Tuple3<String, Long, Long>>() {});
        DataStream<RowData> rows = events
            .transform("views-preagg", partialType, new PreAgg(a))
            .keyBy(t -> t.f0, TypeInformation.of(String.class))
            .transform("window-count", InternalTypeInfo.of(OUT), new WindowCount());

        Plumbing.sink(rows, OUT, key(), a);
        env.execute(a.get("job-name"));
    }
}
