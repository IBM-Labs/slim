package exp2.readall;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.types.logical.RowType;

import java.util.Collections;
import java.util.Set;

public final class ReadAllTableSinkFactory implements DynamicTableSinkFactory {
    @Override
    public String factoryIdentifier() {
        return "readall";
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Collections.emptySet();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Collections.emptySet();
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        RowType type = (RowType) context.getPhysicalRowDataType().getLogicalType();
        return new TableSink(type);
    }

    static final class TableSink implements DynamicTableSink {
        private final RowType type;

        TableSink(RowType type) {
            this.type = type;
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogMode requested) {
            return ChangelogMode.all();
        }

        @Override
        public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {

            return SinkV2Provider.of(new ReadAll.RowSink(type, true));
        }

        @Override
        public DynamicTableSink copy() {
            return new TableSink(type);
        }

        @Override
        public String asSummaryString() {
            return "ReadAll";
        }
    }
}
