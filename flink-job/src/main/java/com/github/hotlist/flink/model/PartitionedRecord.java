package com.github.hotlist.flink.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.Serializable;

/**
 * Common interface for cleaned/dirty records written to Hive-partitioned HDFS directories.
 */
public interface PartitionedRecord extends Serializable {

    String getDt();

    String getHr();

    String toJson(ObjectMapper mapper) throws JsonProcessingException;

    String toTsv();
}
