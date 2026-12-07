package com.github.hotlist.flink.cleaner;

import com.github.hotlist.flink.model.CleanedGitHubEvent;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KeyedDedupProcessFunctionTest {

    @Test
    void testDeduplicatesRepeatedKeys() throws Exception {
        KeyedDedupProcessFunction<CleanedGitHubEvent> fn = new KeyedDedupProcessFunction<>(24);
        KeyedProcessOperator<String, CleanedGitHubEvent, CleanedGitHubEvent> operator = new KeyedProcessOperator<>(fn);

        try (KeyedOneInputStreamOperatorTestHarness<String, CleanedGitHubEvent, CleanedGitHubEvent> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(operator, CleanedGitHubEvent::getEventId, Types.STRING)) {
            harness.open();

            CleanedGitHubEvent e1 = new CleanedGitHubEvent();
            e1.setEventId("evt-1");
            CleanedGitHubEvent e1Dup = new CleanedGitHubEvent();
            e1Dup.setEventId("evt-1");
            CleanedGitHubEvent e2 = new CleanedGitHubEvent();
            e2.setEventId("evt-2");

            harness.processElement(e1, 100L);
            harness.processElement(e1Dup, 200L);
            harness.processElement(e2, 300L);

            assertEquals(2, harness.extractOutputValues().size());
            assertEquals("evt-1", harness.extractOutputValues().get(0).getEventId());
            assertEquals("evt-2", harness.extractOutputValues().get(1).getEventId());
        }
    }
}
