package software.example.spool.synthea;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import software.spool.mounter.api.model.AggregatedRecord;
import software.spool.mounter.api.model.GenericRecord;
import software.spool.mounter.api.port.MountAggregator;
import software.spool.mounter.api.port.PartitionedRecord;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class ConditionPrevalenceMountAggregator implements MountAggregator<byte[]> {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public Stream<AggregatedRecord<byte[]>> aggregate(Stream<PartitionedRecord<GenericRecord>> records) {
        List<PartitionedRecord<GenericRecord>> all = records.collect(Collectors.toList());
        if (all.isEmpty()) return Stream.empty();
        try {
            return Stream.of(new AggregatedRecord<>(all.get(0).record(), buildPrevalenceReport(all)));
        } catch (Exception e) {
            return Stream.empty();
        }
    }

    private byte[] buildPrevalenceReport(List<PartitionedRecord<GenericRecord>> records) throws Exception {
        Map<String, String> descriptionByCode = new LinkedHashMap<>();
        Map<String, Set<String>> patientsByCode = new LinkedHashMap<>();
        Set<String> allPatients = new HashSet<>();

        for (PartitionedRecord<GenericRecord> r : records) {
            GenericRecord rec = r.record();
            String code = rec.getNested("payload").getString("CODE");
            String description = rec.getNested("payload").getString("DESCRIPTION");
            String patient = rec.getNested("payload").getString("PATIENT");
            if (code == null || patient == null) continue;
            descriptionByCode.putIfAbsent(code, description);
            patientsByCode.computeIfAbsent(code, k -> new HashSet<>()).add(patient);
            allPatients.add(patient);
        }

        int populationSize = allPatients.size();
        List<Map.Entry<String, Set<String>>> sorted = new ArrayList<>(patientsByCode.entrySet());
        sorted.sort((a, b) -> Integer.compare(b.getValue().size(), a.getValue().size()));

        ArrayNode conditionsArray = MAPPER.createArrayNode();
        for (Map.Entry<String, Set<String>> entry : sorted) {
            int count = entry.getValue().size();
            double prevalence = populationSize > 0
                    ? Math.round((count * 100.0 / populationSize) * 10.0) / 10.0
                    : 0.0;
            conditionsArray.add(MAPPER.createObjectNode()
                    .put("code", entry.getKey())
                    .put("description", descriptionByCode.get(entry.getKey()))
                    .put("patient_count", count)
                    .put("prevalence_pct", prevalence));
        }

        ObjectNode root = MAPPER.createObjectNode();
        root.put("date", LocalDate.now().toString());
        root.put("population_size", populationSize);
        root.put("total_conditions_recorded", records.size());
        root.set("conditions", conditionsArray);
        return MAPPER.writeValueAsBytes(root);
    }
}
