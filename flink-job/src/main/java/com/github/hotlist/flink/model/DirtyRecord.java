package com.github.hotlist.flink.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.StringJoiner;

/**
 * Side-output record capturing malformed or invalid Kafka messages for auditing.
 */
public class DirtyRecord implements PartitionedRecord {

    private static final long serialVersionUID = 1L;

    private String sourceTopic;
    private String errorReason;
    private String rawPayload;
    private String rejectedAt;
    private long rejectedTsMs;
    private String dt;
    private String hr;

    public DirtyRecord() {}

    public DirtyRecord(
            String sourceTopic,
            String errorReason,
            String rawPayload,
            String rejectedAt,
            long rejectedTsMs,
            String dt,
            String hr) {
        this.sourceTopic = sourceTopic;
        this.errorReason = errorReason;
        this.rawPayload = rawPayload;
        this.rejectedAt = rejectedAt;
        this.rejectedTsMs = rejectedTsMs;
        this.dt = dt;
        this.hr = hr;
    }

    @Override
    public String toJson(ObjectMapper mapper) throws JsonProcessingException {
        return mapper.writeValueAsString(this);
    }

    @Override
    public String toTsv() {
        StringJoiner sj = new StringJoiner("\t");
        sj.add(safe(sourceTopic))
          .add(safe(errorReason))
          .add(safe(rawPayload))
          .add(safe(rejectedAt))
          .add(String.valueOf(rejectedTsMs))
          .add(safe(dt))
          .add(safe(hr));
        return sj.toString();
    }

    private static String safe(String v) {
        if (v == null) {
            return "";
        }
        return v.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ');
    }

    public String getSourceTopic() { return sourceTopic; }
    public void setSourceTopic(String sourceTopic) { this.sourceTopic = sourceTopic; }

    public String getErrorReason() { return errorReason; }
    public void setErrorReason(String errorReason) { this.errorReason = errorReason; }

    public String getRawPayload() { return rawPayload; }
    public void setRawPayload(String rawPayload) { this.rawPayload = rawPayload; }

    public String getRejectedAt() { return rejectedAt; }
    public void setRejectedAt(String rejectedAt) { this.rejectedAt = rejectedAt; }

    public long getRejectedTsMs() { return rejectedTsMs; }
    public void setRejectedTsMs(long rejectedTsMs) { this.rejectedTsMs = rejectedTsMs; }

    @Override
    public String getDt() { return dt; }
    public void setDt(String dt) { this.dt = dt; }

    @Override
    public String getHr() { return hr; }
    public void setHr(String hr) { this.hr = hr; }
}
