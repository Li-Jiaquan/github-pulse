package com.github.hotlist.flink.model;

import java.io.Serializable;

/**
 * Lightweight telemetry signal emitted by deduplication and dirty-record branches.
 */
public class PipelineSignal implements Serializable {

    private static final long serialVersionUID = 1L;

    private String dt;
    private String hr;
    private String signalType; // PASSED | DUPLICATE | DIRTY

    public PipelineSignal() {}

    public PipelineSignal(String dt, String hr, String signalType) {
        this.dt = dt;
        this.hr = hr;
        this.signalType = signalType;
    }

    public String getDt() { return dt; }
    public void setDt(String dt) { this.dt = dt; }
    public String getHr() { return hr; }
    public void setHr(String hr) { this.hr = hr; }
    public String getSignalType() { return signalType; }
    public void setSignalType(String signalType) { this.signalType = signalType; }
}
