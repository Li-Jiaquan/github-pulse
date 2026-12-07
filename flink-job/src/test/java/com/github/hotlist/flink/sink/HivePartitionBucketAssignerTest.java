package com.github.hotlist.flink.sink;

import com.github.hotlist.flink.model.CleanedGitHubEvent;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class HivePartitionBucketAssignerTest {

    @Test
    void testBucketIdFormatting() {
        HivePartitionBucketAssigner<CleanedGitHubEvent> assigner = new HivePartitionBucketAssigner<>();
        CleanedGitHubEvent event = new CleanedGitHubEvent();
        event.setDt("2026-12-07");
        event.setHr("21");

        assertEquals("dt=2026-12-07/hr=21", assigner.getBucketId(event, null));

        CleanedGitHubEvent empty = new CleanedGitHubEvent();
        assertEquals("dt=unknown/hr=00", assigner.getBucketId(empty, null));
    }
}
