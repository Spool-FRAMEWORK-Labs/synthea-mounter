package software.example.spool.synthea;

import software.spool.core.model.spool.SpoolNode;
import software.spool.core.model.vo.PartitionKey;
import software.spool.core.utils.polling.PollingPolicy;
import software.spool.infrastructure.PluginResolver;
import software.spool.infrastructure.spi.provider.PluginConfiguration;
import software.spool.infrastructure.spi.provider.bus.EventBusProvider;
import software.spool.infrastructure.spi.provider.dataLake.PartitionedReaderProvider;
import software.spool.infrastructure.spi.provider.datamart.DataMartWriterProvider;
import software.spool.mounter.api.Mounter;
import software.spool.mounter.api.adapter.AlwaysClosedWindowPolicy;
import software.spool.mounter.api.adapter.NoOpMountCheckpoint;
import software.spool.mounter.api.builder.MounterBuilderFactory;
import software.spool.mounter.api.model.GenericRecord;
import software.spool.mounter.api.port.ExtensionResolver;
import software.spool.mounter.api.port.MountTarget;

import java.io.IOException;
import java.time.LocalDate;

public class Application {
    private static final String DATA_LAKE_PATH = "D:/spool/datalake";

    public Application() throws IOException {
        SpoolNode node = SpoolNode.create();
        node.register(initializeMounter());
        node.start();
    }

    private Mounter initializeMounter() {
        return MounterBuilderFactory.<GenericRecord, byte[]>polling(
                PluginResolver.resolve(PartitionedReaderProvider.class,
                        PluginConfiguration.builder().with("path", DATA_LAKE_PATH).build()))
                .aggregatingWith(new ConditionPrevalenceMountAggregator())
                .mount()
                    .onTarget(MountTarget.transformation("Synthea-Prevalence", buildConditionsPartitionKey(), ExtensionResolver.auto()))
                    .writingWith(PluginResolver.get(DataMartWriterProvider.class, "RAW_FILE_SYSTEM")
                            .create(PluginConfiguration.builder().with("path", DATA_LAKE_PATH).build()))
                    .partitioningWith((r, p, t) -> buildOutputPartitionKey())
                    .and()
                .checkpoint()
                    .windowPolicy(new AlwaysClosedWindowPolicy())
                    .checkpoint(new NoOpMountCheckpoint())
                    .and()
                .scheduling()
                    .pollingWith(PollingPolicy.ONCE)
                    .emittingWith(PluginResolver.resolve(EventBusProvider.class, PluginConfiguration.empty()))
                    .and()
                .build();
    }

    private static PartitionKey buildConditionsPartitionKey() {
        LocalDate today = LocalDate.now();
        return PartitionKey.ofEntriesWithoutDate()
                .with("year", String.valueOf(today.getYear()))
                .with("month", String.format("%02d", today.getMonthValue()))
                .with("day", String.format("%02d", today.getDayOfMonth()))
                .with("source", "synthea-api")
                .with("_type", "conditions")
                .build();
    }

    private static PartitionKey buildOutputPartitionKey() {
        LocalDate today = LocalDate.now();
        return PartitionKey.ofEntriesWithoutDate()
                .with("year", String.valueOf(today.getYear()))
                .with("month", String.format("%02d", today.getMonthValue()))
                .with("day", String.format("%02d", today.getDayOfMonth()))
                .build();
    }

    public static void run() throws IOException {
        new Application();
    }
}
