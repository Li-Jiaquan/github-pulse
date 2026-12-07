package com.github.hotlist.flink.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.StringJoiner;

/**
 * Real-time Flink pipeline health & quality telemetry POJO.
 */
public class PipelineHealthMetric implements PartitionedRecord {

    private static final long serialVersionUID = 1L;

    private String statDate;
    private String currentPartition;
    private long eventsReceived;
    private long eventsPassed;
    private long eventsDuplicateDropped;
    private long dirtyRecordCount;
    private double dedupHitRatePct;
    private String updatedAt;
    private long updatedTsMs;
    private String dt;
    private String hr;

    public PipelineHealthMetric() {}

    @Override
    public String toJson(ObjectMapper mapper) throws JsonProcessingException {
        return mapper.writeValueAsString(this);
    }

    @Override
    public String toTsv() {
        StringJoiner sj = new StringJoiner("\t");
        sj.add(safe(statDate))
          .add(safe(currentPartition))
          .add(String.valueOf(eventsReceived))
          .add(String.valueOf(eventsPassed))
          .add(String.valueOf(eventsDuplicateDropped))
          .add(String.valueOf(dirtyRecordCount))
          .add(String.valueOf(dedupHitRatePct))
          .add(safe(updatedAt))
          .add(String.valueOf(updatedTsMs))
          .add(safe(dt))
          .add(safe(hr));
        return sj.toString();
    }

    private static String safe(String v) {
        return v == null ? "" : v.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ');
    }

    public String getStatDate() { return statDate; }
    public void setStatDate(String statDate) { this.statDate = statDate; }
    public String getCurrentPartition() { return currentPartition; }
    public void setCurrentPartition(String currentPartition) { this.currentPartition = currentPartition; }
    public long getEventsReceived() { return eventsReceived; }
    public void setEventsReceived(long eventsReceived) { this.eventsReceived = eventsReceived; }
    public long getEventsPassed() { return eventsPassed; }
    public void setEventsPassed(long eventsPassed) { this.eventsPassed = eventsPassed; }
    public long getEventsDuplicateDropped() { return eventsDuplicateDropped; }
    public void setEventsDuplicateDropped(long eventsDuplicateDropped) { this.eventsDuplicateDropped = eventsDuplicateDropped; }
    public long getDirtyRecordCount() { return dirtyRecordCount; }
    public void setDirtyRecordCount(long dirtyRecordCount) { this.dirtyRecordCount = dirtyRecordCount; }
    public double getDedupHitRatePct() { return dedupHitRatePct; }
    public void setDedupHitRatePct(double dedupHitRatePct) { this.dedupHitRatePct = dedupHitRatePct; }
    public String getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(String updatedAt) { this.updatedAt = updatedAt; }
    public long getUpdatedTsMs() { return updatedTsMs; }
    public void setUpdatedTsMs(long updatedTsMs) { this.updatedTsMs = updatedTsMs; }
    @Override
    public String getDt() { return dt; }
    public void setDt(String dt) { this.dt = dt; }
    @Override
    public String getHr() { return hr; }
    public void setHr(String hr) { this.hr = hr; }
}
