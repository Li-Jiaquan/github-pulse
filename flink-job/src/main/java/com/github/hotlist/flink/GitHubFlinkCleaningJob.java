package com.github.hotlist.flink;

import com.github.hotlist.flink.analytics.DailyOverviewProcessFunction;
import com.github.hotlist.flink.analytics.DailyRepoEcosystemProcessFunction;
import com.github.hotlist.flink.analytics.DailyRepoStatsProcessFunction;
import com.github.hotlist.flink.analytics.DailyTopNRankProcessFunction;
import com.github.hotlist.flink.analytics.PipelineHealthProcessFunction;
import com.github.hotlist.flink.analytics.RepoLanguageEnrichFunction;
import com.github.hotlist.flink.cleaner.EventCleaningProcessFunction;
import com.github.hotlist.flink.cleaner.KeyedDedupProcessFunction;
import com.github.hotlist.flink.cleaner.RepoCleaningProcessFunction;
import com.github.hotlist.flink.config.JobConfig;
import com.github.hotlist.flink.model.CleanedGitHubEvent;
import com.github.hotlist.flink.model.CleanedGitHubRepo;
import com.github.hotlist.flink.model.DailyLanguageMetric;
import com.github.hotlist.flink.model.DailyOverviewMetric;
import com.github.hotlist.flink.model.DailyRepoMetric;
import com.github.hotlist.flink.model.DailyRisingRepoMetric;
import com.github.hotlist.flink.model.DailyTopicMetric;
import com.github.hotlist.flink.model.DirtyRecord;
import com.github.hotlist.flink.model.PipelineHealthMetric;
import com.github.hotlist.flink.model.PipelineSignal;
import com.github.hotlist.flink.sink.MySqlSinkFactory;
import com.github.hotlist.flink.sink.OutputSinkFactory;
import com.github.hotlist.flink.source.InputSourceFactory;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Main Apache Flink 2.3.1 streaming ETL & real-time analytics job.
 */
public class GitHubFlinkCleaningJob {

    private static final Logger LOG = LoggerFactory.getLogger(GitHubFlinkCleaningJob.class);

    public static void main(String[] args) throws Exception {
        JobConfig config = JobConfig.fromArgs(args);

        Configuration flinkConf = new Configuration();
        if (!config.getCheckpointDir().isBlank()) {
            flinkConf.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
            flinkConf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, config.getCheckpointDir());
            flinkConf.set(
                    CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                    ExternalizedCheckpointRetention.DELETE_ON_CANCELLATION);
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(flinkConf);
        env.setParallelism(config.getParallelism());

        if (config.getCheckpointIntervalMs() > 0 && "kafka".equals(config.getSourceMode())) {
            env.enableCheckpointing(config.getCheckpointIntervalMs(), CheckpointingMode.EXACTLY_ONCE);
            env.getCheckpointConfig().setMinPauseBetweenCheckpoints(10000L);
            env.getCheckpointConfig().setCheckpointTimeout(120000L);
        }

        boolean mysqlEnabled = !config.getMysqlUrl().isBlank();
        LOG.info(
                "Starting GitHubFlinkCleaningJob mode={} sourceMode={} kafka={} output={} realtimeStats={} "
                        + "intervalMin={} topN={} dualBot={} mysqlEnabled={} parallelism={}",
                config.getMode(),
                config.getSourceMode(),
                config.getKafkaBootstrap(),
                config.getOutputPath(),
                config.isEnableRealtimeStats(),
                config.getRealtimeUpdateIntervalMin(),
                config.getRealtimeTopN(),
                config.isDualBotRanking(),
                mysqlEnabled,
                config.getParallelism()
        );

        List<DataStream<DirtyRecord>> dirtyStreams = new ArrayList<>();
        List<DataStream<PipelineSignal>> signalStreams = new ArrayList<>();
        String mode = config.getMode();
        boolean runEvents = "all".equals(mode) || "events".equals(mode);
        boolean runRepos = "all".equals(mode) || "repos".equals(mode);

        DataStream<CleanedGitHubRepo> dedupRepos = null;
        if (runRepos) {
            DataStream<String> rawRepos = InputSourceFactory.createSource(
                    env, config, config.getKafkaReposTopic(), "github-repos-source");

            SingleOutputStreamOperator<CleanedGitHubRepo> cleanedRepos = rawRepos
                    .process(new RepoCleaningProcessFunction(
                            config.getKafkaReposTopic(),
                            config.getPartitionTimezone()))
                    .name("clean-github-repos");

            dirtyStreams.add(cleanedRepos.getSideOutput(RepoCleaningProcessFunction.DIRTY_REPO_TAG));

            SingleOutputStreamOperator<CleanedGitHubRepo> dedupReposOp = cleanedRepos
                    .keyBy(repo -> repo.getSnapshotId() + ":" + repo.getRepoId())
                    .process(new KeyedDedupProcessFunction<>(config.getDedupTtlHours()))
                    .returns(CleanedGitHubRepo.class)
                    .name("dedup-github-repos");

            dedupRepos = dedupReposOp;

            // Persist DWD hot repos to HDFS
            dedupRepos
                    .sinkTo(OutputSinkFactory.createPartitionedSink(config, "dwd_github_hot_repos"))
                    .name("sink-dwd-github-hot-repos");

            // Real-time Rising Repos + Language Distribution + Hot Topics
            if (config.isEnableRealtimeStats()) {
                SingleOutputStreamOperator<DailyRisingRepoMetric> risingStream = dedupRepos
                        .keyBy(CleanedGitHubRepo::getDt)
                        .process(new DailyRepoEcosystemProcessFunction(20, 20, config.getPartitionTimezone()))
                        .name("compute-daily-repo-ecosystem");

                risingStream
                        .sinkTo(OutputSinkFactory.createPartitionedSink(config, "ads_github_rising_repos"))
                        .name("sink-hdfs-rising-repos");
                if (mysqlEnabled) {
                    risingStream
                            .sinkTo(MySqlSinkFactory.createDailyRisingReposSink(config))
                            .name("sink-mysql-rising-repos");
                }

                DataStream<DailyLanguageMetric> langStream =
                        risingStream.getSideOutput(DailyRepoEcosystemProcessFunction.LANGUAGE_STATS_TAG);
                langStream
                        .sinkTo(OutputSinkFactory.createPartitionedSink(config, "ads_github_daily_language_stats"))
                        .name("sink-hdfs-daily-language");
                if (mysqlEnabled) {
                    langStream
                            .sinkTo(MySqlSinkFactory.createDailyLanguageSink(config))
                            .name("sink-mysql-daily-language");
                }

                DataStream<DailyTopicMetric> topicStream =
                        risingStream.getSideOutput(DailyRepoEcosystemProcessFunction.TOPIC_STATS_TAG);
                topicStream
                        .sinkTo(OutputSinkFactory.createPartitionedSink(config, "ads_github_daily_topic_stats"))
                        .name("sink-hdfs-daily-topic");
                if (mysqlEnabled) {
                    topicStream
                            .sinkTo(MySqlSinkFactory.createDailyTopicSink(config))
                            .name("sink-mysql-daily-topic");
                }
            }
        }

        if (runEvents) {
            DataStream<String> rawEvents = InputSourceFactory.createSource(
                    env, config, config.getKafkaEventsTopic(), "github-events-source");

            SingleOutputStreamOperator<CleanedGitHubEvent> cleanedEvents = rawEvents
                    .process(new EventCleaningProcessFunction(
                            config.getKafkaEventsTopic(),
                            config.getPartitionTimezone()))
                    .name("clean-github-events");

            dirtyStreams.add(cleanedEvents.getSideOutput(EventCleaningProcessFunction.DIRTY_EVENT_TAG));

            SingleOutputStreamOperator<CleanedGitHubEvent> dedupEventsOp = cleanedEvents
                    .keyBy(CleanedGitHubEvent::getEventId)
                    .process(new KeyedDedupProcessFunction<>(config.getDedupTtlHours()))
                    .returns(CleanedGitHubEvent.class)
                    .name("dedup-github-events");

            signalStreams.add(dedupEventsOp.getSideOutput(KeyedDedupProcessFunction.DEDUP_SIGNAL_TAG));

            DataStream<CleanedGitHubEvent> enrichedEvents = (dedupRepos != null)
                    ? dedupEventsOp
                            .keyBy(CleanedGitHubEvent::getRepoName)
                            .connect(dedupRepos.keyBy(CleanedGitHubRepo::getRepoName))
                            .process(new RepoLanguageEnrichFunction())
                            .name("enrich-event-language")
                    : dedupEventsOp;

            // Branch A: Persist cleaned DWD events to HDFS for weekly/monthly/yearly analytics
            enrichedEvents
                    .sinkTo(OutputSinkFactory.createPartitionedSink(config, "dwd_github_events"))
                    .name("sink-dwd-github-events");

            // Branch B: Real-time daily leaderboard (resets at 00:00, refreshes every 5 minutes)
            if (config.isEnableRealtimeStats()) {
                List<DataStream<DailyRepoMetric>> perRepoStreams = new ArrayList<>();

                if (config.isDualBotRanking() || config.isExcludeBotsInRanking()) {
                    perRepoStreams.add(
                            enrichedEvents
                                    .filter(e -> !e.isBot())
                                    .name("filter-human-events")
                                    .keyBy(e -> e.getDt() + "|" + e.getRepoName())
                                    .process(new DailyRepoStatsProcessFunction(
                                            config.getRealtimeUpdateIntervalMin(),
                                            config.getPartitionTimezone(),
                                            true))
                                    .name("accumulate-daily-repo-human")
                    );
                }

                if (config.isDualBotRanking() || !config.isExcludeBotsInRanking()) {
                    perRepoStreams.add(
                            enrichedEvents
                                    .keyBy(e -> e.getDt() + "|" + e.getRepoName())
                                    .process(new DailyRepoStatsProcessFunction(
                                            config.getRealtimeUpdateIntervalMin(),
                                            config.getPartitionTimezone(),
                                            false))
                                    .name("accumulate-daily-repo-all")
                    );
                }

                DataStream<DailyRepoMetric> mergedRepoStats = perRepoStreams.get(0);
                for (int i = 1; i < perRepoStreams.size(); i++) {
                    mergedRepoStats = mergedRepoStats.union(perRepoStreams.get(i));
                }

                DataStream<DailyRepoMetric> dailyRankingStream = mergedRepoStats
                        .keyBy(m -> m.getStatDate() + "|" + m.isBotFiltered())
                        .process(new DailyTopNRankProcessFunction(
                                config.getRealtimeTopN(),
                                config.getPartitionTimezone()))
                        .name("rank-daily-top-n");

                dailyRankingStream
                        .sinkTo(OutputSinkFactory.createPartitionedSink(config, "ads_github_daily_ranking"))
                        .name("sink-hdfs-daily-ranking");

                if (mysqlEnabled) {
                    dailyRankingStream
                            .sinkTo(MySqlSinkFactory.createDailyRankingSink(config))
                            .name("sink-mysql-daily-ranking");
                }

                DataStream<DailyOverviewMetric> dailyOverviewStream = enrichedEvents
                        .keyBy(CleanedGitHubEvent::getDt)
                        .process(new DailyOverviewProcessFunction(
                                config.getRealtimeUpdateIntervalMin(),
                                config.getPartitionTimezone()))
                        .name("accumulate-daily-overview");

                dailyOverviewStream
                        .sinkTo(OutputSinkFactory.createPartitionedSink(config, "ads_github_daily_overview"))
                        .name("sink-hdfs-daily-overview");

                if (mysqlEnabled) {
                    dailyOverviewStream
                            .sinkTo(MySqlSinkFactory.createDailyOverviewSink(config))
                            .name("sink-mysql-daily-overview");
                    dailyOverviewStream
                            .sinkTo(MySqlSinkFactory.createDailyTrend5mSink(config))
                            .name("sink-mysql-daily-trend-5m");
                }
            }
        }

        if (!dirtyStreams.isEmpty()) {
            DataStream<DirtyRecord> unionDirty = dirtyStreams.get(0);
            for (int i = 1; i < dirtyStreams.size(); i++) {
                unionDirty = unionDirty.union(dirtyStreams.get(i));
            }
            unionDirty
                    .sinkTo(OutputSinkFactory.createPartitionedSink(config, "dwd_github_dirty_records"))
                    .name("sink-dwd-dirty-records");

            if (config.isEnableRealtimeStats()) {
                signalStreams.add(
                        unionDirty
                                .map(d -> new PipelineSignal(d.getDt(), d.getHr(), "DIRTY"))
                                .name("map-dirty-to-signal")
                );
            }
        }

        if (config.isEnableRealtimeStats() && !signalStreams.isEmpty()) {
            DataStream<PipelineSignal> unionSignals = signalStreams.get(0);
            for (int i = 1; i < signalStreams.size(); i++) {
                unionSignals = unionSignals.union(signalStreams.get(i));
            }

            DataStream<PipelineHealthMetric> healthStream = unionSignals
                    .keyBy(PipelineSignal::getDt)
                    .process(new PipelineHealthProcessFunction(
                            config.getRealtimeUpdateIntervalMin(),
                            config.getPartitionTimezone()))
                    .name("compute-pipeline-health");

            healthStream
                    .sinkTo(OutputSinkFactory.createPartitionedSink(config, "ads_flink_pipeline_metrics"))
                    .name("sink-hdfs-pipeline-health");
            if (mysqlEnabled) {
                healthStream
                        .sinkTo(MySqlSinkFactory.createPipelineHealthSink(config))
                        .name("sink-mysql-pipeline-health");
            }
        }

        env.execute("GitHub-HotList-Flink-Cleaning-Job");
    }
}
