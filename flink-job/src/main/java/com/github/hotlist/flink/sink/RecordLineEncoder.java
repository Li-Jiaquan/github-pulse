package com.github.hotlist.flink.sink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.hotlist.flink.cleaner.DataCleaningUtils;
import com.github.hotlist.flink.model.PartitionedRecord;
import org.apache.flink.api.common.serialization.Encoder;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Serializes {@link PartitionedRecord} instances to UTF-8 JSONL or TSV lines.
 */
public class RecordLineEncoder<T extends PartitionedRecord> implements Encoder<T> {

    private static final long serialVersionUID = 1L;

    private final String format;
    private transient ObjectMapper mapper;

    public RecordLineEncoder(String format) {
        this.format = format;
    }

    @Override
    public void encode(T element, OutputStream stream) throws IOException {
        if (mapper == null) {
            mapper = DataCleaningUtils.createObjectMapper();
        }
        String line = "tsv".equalsIgnoreCase(format) ? element.toTsv() : element.toJson(mapper);
        stream.write(line.getBytes(StandardCharsets.UTF_8));
        stream.write('\n');
    }
}
