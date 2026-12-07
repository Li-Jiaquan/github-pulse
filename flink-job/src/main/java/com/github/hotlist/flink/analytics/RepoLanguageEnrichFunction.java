package com.github.hotlist.flink.analytics;

import com.github.hotlist.flink.model.CleanedGitHubEvent;
import com.github.hotlist.flink.model.CleanedGitHubRepo;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Enriches streaming {@link CleanedGitHubEvent} records with repository `language`
 * learned from the `github-hot-repos` snapshot stream (keyed by `repoName`).
 */
public class RepoLanguageEnrichFunction
        extends KeyedCoProcessFunction<String, CleanedGitHubEvent, CleanedGitHubRepo, CleanedGitHubEvent> {

    private static final long serialVersionUID = 1L;

    private transient ValueState<String> languageState;

    @Override
    public void open(OpenContext openContext) {
        StateTtlConfig ttlConfig = StateTtlConfig.newBuilder(Duration.ofDays(7))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();
        ValueStateDescriptor<String> desc = new ValueStateDescriptor<>("repo-language-cache", Types.STRING);
        desc.enableTimeToLive(ttlConfig);
        this.languageState = getRuntimeContext().getState(desc);
    }

    @Override
    public void processElement1(CleanedGitHubEvent event, Context ctx, Collector<CleanedGitHubEvent> out) throws Exception {
        String cachedLang = languageState.value();
        if (cachedLang != null && !cachedLang.isBlank()) {
            event.setLanguage(cachedLang);
        } else if (event.getLanguage() == null || event.getLanguage().isBlank()) {
            event.setLanguage("Unknown");
        }
        out.collect(event);
    }

    @Override
    public void processElement2(CleanedGitHubRepo repo, Context ctx, Collector<CleanedGitHubEvent> out) throws Exception {
        String lang = repo.getLanguage();
        if (lang != null && !lang.isBlank() && !"Unknown".equalsIgnoreCase(lang)) {
            languageState.update(lang.trim());
        }
    }
}
