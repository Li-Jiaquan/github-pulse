import type { Locale } from '../i18n';
import type {
  DataSourceMode,
  EventCategoryItem,
  LanguageItem,
  PeriodKey,
  PulseDataset,
  RepoRankItem,
  RisingRepoItem,
  TopicItem,
  TrendPoint,
} from './pulseData';

export interface ApiDashboardResponse {
  meta?: {
    period?: string;
    period_key?: string;
    period_label?: string;
    period_subtitle?: string;
    bot_filtered?: boolean;
    updated_at?: string;
    timezone?: string;
    demo_mode?: boolean;
  };
  overview?: {
    total_events?: number;
    human_events?: number;
    bot_events?: number;
    star_events?: number;
    fork_events?: number;
    engagement_events?: number;
    code_events?: number;
    collaboration_events?: number;
    release_events?: number;
    other_events?: number;
    total_heat_score?: number;
    active_repo_count?: number;
    avg_ingest_latency_ms?: number;
    heat_delta_pct?: number | null;
    active_repo_delta_pct?: number | null;
  };
  ranking?: Array<{
    rank_no?: number;
    alt_rank_no?: number | null;
    repo_id?: number;
    repo_name?: string;
    repo_url?: string;
    language?: string;
    description?: string;
    total_heat_score?: number;
    total_events?: number;
    star_events?: number;
    fork_events?: number;
    pr_events?: number;
    push_events?: number;
  }>;
  trend?: Array<{
    label?: string;
    total_events?: number;
    human_events?: number;
    bot_events?: number;
    total_heat_score?: number;
  }>;
  languages?: Array<{
    language?: string;
    repo_count?: number;
    primary_metric?: number;
    total_stars?: number;
    metric_label?: string;
  }>;
  rising_repos?: Array<{
    repo_name?: string;
    repo_url?: string;
    language?: string;
    fork_to_star_ratio?: number;
    stars_per_day?: number;
  }>;
  topics?: Array<{
    topic?: string;
    repo_count?: number;
    languages?: string[];
  }>;
  pipeline?: {
    current_partition?: string;
    dedup_hit_rate_pct?: number;
    dirty_record_count?: number;
    flink?: {
      status?: string;
      job_state?: string;
      completed_checkpoints?: number;
    };
  };
}

const PERIOD_TEXT: Record<
  Locale,
  Record<PeriodKey, { periodLabel: string; leaderboardTitle: string; trendTitle: string }>
> = {
  zh: {
    daily: { periodLabel: '日榜', leaderboardTitle: '单日开源热榜', trendTitle: '单日热度走势' },
    weekly: { periodLabel: '周榜', leaderboardTitle: '每周开源热榜', trendTitle: '每周热度走势' },
    monthly: { periodLabel: '月榜', leaderboardTitle: '月度开源热榜', trendTitle: '月度热度走势' },
    yearly: { periodLabel: '年榜', leaderboardTitle: '年度开源热榜', trendTitle: '年度热度走势' },
  },
  en: {
    daily: { periodLabel: 'Daily', leaderboardTitle: 'Daily Leaderboard', trendTitle: 'Daily Momentum' },
    weekly: { periodLabel: 'Weekly', leaderboardTitle: 'Weekly Leaderboard', trendTitle: 'Weekly Momentum' },
    monthly: { periodLabel: 'Monthly', leaderboardTitle: 'Monthly Leaderboard', trendTitle: 'Monthly Momentum' },
    yearly: { periodLabel: 'Yearly', leaderboardTitle: 'Yearly Leaderboard', trendTitle: 'Yearly Momentum' },
  },
};

function formatDateTag(periodKey: string | undefined, period: PeriodKey, locale: Locale): string {
  if (!periodKey || periodKey === '-') {
    return PERIOD_TEXT[locale][period].periodLabel;
  }
  if (/^\d{4}-W\d{2}$/i.test(periodKey)) {
    return periodKey.replace('-', ' · ');
  }
  return periodKey.replace(/-/g, '.');
}

function hashSeed(text: string): number {
  let h = 2166136261;
  for (let i = 0; i < text.length; i++) {
    h ^= text.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}

function buildSparkline(baseCurve: number[], repoName: string, points = 12): number[] {
  const seed = hashSeed(repoName);
  const src = baseCurve.length >= 2 ? baseCurve : [22, 28, 34, 41, 48, 55, 62, 69, 76, 83, 91, 100];
  const maxVal = Math.max(...src, 1);
  const out: number[] = [];
  for (let i = 0; i < points; i++) {
    const pos = (i / Math.max(1, points - 1)) * (src.length - 1);
    const lo = Math.floor(pos);
    const hi = Math.min(src.length - 1, lo + 1);
    const frac = pos - lo;
    const interp = src[lo] * (1 - frac) + src[hi] * frac;
    const norm = Math.round((interp / maxVal) * 85) + 12;
    const jitter = (((seed >> (i % 16)) & 7) - 3) * 2;
    out.push(Math.max(8, Math.min(100, norm + jitter)));
  }
  return out;
}

function buildRisingSparkline(starsPerDay: number, repoName: string): number[] {
  const end = Math.max(1, Math.round(starsPerDay));
  const seed = hashSeed(repoName);
  const ratios = [0.28, 0.42, 0.39, 0.56, 0.64, 0.84, 1.0];
  return ratios.map((r, i) => {
    if (i === ratios.length - 1) return end;
    const wiggle = 1 + ((((seed >> (i * 3)) & 7) - 3) * 0.04);
    return Math.max(1, Math.round(end * r * wiggle));
  });
}

function resampleTrend(
  raw: NonNullable<ApiDashboardResponse['trend']>,
  topRepo: string,
  period: PeriodKey,
  overviewEvents: number,
  overviewHeat: number,
  botFiltered: boolean,
  locale: Locale,
): TrendPoint[] {
  const isEn = locale === 'en';
  if (!raw.length) {
    return [
      {
        time: period === 'daily' ? (isEn ? 'Now' : '当前') : PERIOD_TEXT[locale][period].periodLabel,
        heatScore: Math.max(1, Math.round(overviewHeat)),
        eventVolume: Math.max(0, Math.round(overviewEvents)),
        topRepo,
        milestoneTitle: isEn ? 'Current Snapshot' : '当前统计快照',
        milestoneNote: isEn
          ? 'Waiting for additional time buckets to build the full curve'
          : '等待更多时间窗口数据写入后自动生成完整曲线',
      },
    ];
  }

  const maxBuckets = 13;
  let buckets: Array<{ time: string; heatScore: number; eventVolume: number }>;
  if (raw.length <= maxBuckets) {
    buckets = raw.map((item, idx) => {
      const vol = botFiltered && item.human_events != null
        ? Number(item.human_events)
        : Number(item.total_events ?? 0);
      return {
        time: String(item.label || `T${idx + 1}`),
        heatScore: Math.round(Number(item.total_heat_score ?? 0)),
        eventVolume: Math.max(0, Math.round(vol)),
      };
    });
  } else {
    buckets = [];
    const step = raw.length / maxBuckets;
    for (let b = 0; b < maxBuckets; b++) {
      const start = Math.floor(b * step);
      const end = Math.min(raw.length, Math.floor((b + 1) * step));
      let volSum = 0;
      let maxHeat = 0;
      let label = String(raw[Math.max(0, end - 1)]?.label || `T${b + 1}`);
      for (let i = start; i < end; i++) {
        const row = raw[i];
        const vol = botFiltered && row.human_events != null
          ? Number(row.human_events)
          : Number(row.total_events ?? 0);
        volSum += Math.max(0, Math.round(vol));
        maxHeat = Math.max(maxHeat, Math.round(Number(row.total_heat_score ?? 0)));
      }
      buckets.push({ time: label, heatScore: maxHeat, eventVolume: volSum });
    }
  }

  const peakIdx = buckets.reduce((best, cur, i) => (cur.eventVolume > buckets[best].eventVolume ? i : best), 0);
  const lastIdx = buckets.length - 1;
  const midIdx = buckets.length >= 6 ? Math.floor(buckets.length / 2) : -1;

  return buckets.map((b, i) => {
    let milestoneTitle: string | undefined;
    let milestoneNote: string | undefined;
    if (i === 0) {
      milestoneTitle = isEn ? `${b.time} Start` : `${b.time} 周期起点`;
      milestoneNote = isEn
        ? `${b.eventVolume.toLocaleString('en-US')} events · cumulative heat ${b.heatScore.toLocaleString('en-US')}`
        : `区间事件 ${b.eventVolume.toLocaleString('en-US')} 条，累计热度 ${b.heatScore.toLocaleString('en-US')}`;
    } else if (i === peakIdx && peakIdx !== lastIdx) {
      milestoneTitle = isEn ? `${b.time} Peak` : `${b.time} 活跃峰值`;
      milestoneNote = isEn
        ? `Highest interval volume (${b.eventVolume.toLocaleString('en-US')} events)`
        : `本周期最高区间事件量（${b.eventVolume.toLocaleString('en-US')} 条）`;
    } else if (i === midIdx && midIdx !== peakIdx) {
      milestoneTitle = isEn ? `${b.time} Midpoint` : `${b.time} 中段态势`;
      milestoneNote = isEn
        ? `Cumulative heat reached ${b.heatScore.toLocaleString('en-US')}`
        : `累计热度推进至 ${b.heatScore.toLocaleString('en-US')}`;
    } else if (i === lastIdx) {
      milestoneTitle = isEn ? `${b.time} Latest` : `${b.time} 最新窗口`;
      milestoneNote = isEn
        ? `Leading repo ${topRepo} · cumulative heat ${b.heatScore.toLocaleString('en-US')}`
        : `领涨项目 ${topRepo}，当前累计热度 ${b.heatScore.toLocaleString('en-US')}`;
    }
    return {
      time: b.time,
      heatScore: b.heatScore,
      eventVolume: b.eventVolume,
      topRepo,
      milestoneTitle,
      milestoneNote,
    };
  });
}

export function adaptApiDashboard(
  api: ApiDashboardResponse,
  fallbackPeriod: PeriodKey,
  fallbackFiltered: boolean,
  locale: Locale = 'zh',
): PulseDataset {
  const isEn = locale === 'en';
  const period = (['daily', 'weekly', 'monthly', 'yearly'].includes(String(api.meta?.period))
    ? api.meta!.period
    : fallbackPeriod) as PeriodKey;
  const botFiltered = api.meta?.bot_filtered ?? fallbackFiltered;
  const sourceMode: DataSourceMode = api.meta?.demo_mode ? 'demo' : 'live';
  const text = PERIOD_TEXT[locale][period];

  const ov = api.overview ?? {};
  const humanEvents = Math.max(0, Math.round(Number(ov.human_events ?? 0)));
  const botEvents = Math.max(0, Math.round(Number(ov.bot_events ?? 0)));
  const rawTotal = humanEvents + botEvents || Math.max(0, Math.round(Number(ov.total_events ?? 0)));
  const displayedEvents = botFiltered ? (humanEvents > 0 ? humanEvents : rawTotal) : rawTotal;
  const botPct = rawTotal > 0 ? Number(((botEvents * 100) / rawTotal).toFixed(1)) : 0;
  const totalHeatScore = Math.round(Number(ov.total_heat_score ?? 0));
  const activeRepos = Math.max(0, Math.round(Number(ov.active_repo_count ?? 0)));
  const starForkTotal = Math.max(0, Math.round(Number(ov.star_events ?? 0) + Number(ov.fork_events ?? 0)));

  const rawCats = [
    { id: 'engagement', name: isEn ? 'Engage' : '互动', sublabel: 'Star / Watch / Fork', count: Number(ov.engagement_events ?? 0), color: '#fb6a39' },
    { id: 'code', name: isEn ? 'Code' : '代码', sublabel: botFiltered ? 'Push / Commit' : 'Push / Commit (+CI)', count: Number(ov.code_events ?? 0), color: '#b9d9ff' },
    { id: 'collab', name: isEn ? 'Collab' : '协作', sublabel: botFiltered ? 'PR / Issue / Review' : 'PR / Issue / Bot', count: Number(ov.collaboration_events ?? 0), color: '#8cd5ae' },
    { id: 'release', name: isEn ? 'Release' : '发布', sublabel: 'Release / Tag', count: Number(ov.release_events ?? 0), color: '#f6ca71' },
    { id: 'other', name: isEn ? 'Other' : '其他', sublabel: 'Wiki / Member', count: Number(ov.other_events ?? 0), color: '#d8c8fa' },
  ];
  const catSum = rawCats.reduce((sum, c) => sum + Math.max(0, c.count), 0);
  const defaultPcts = [34, 29, 24, 8, 5];
  const categories: EventCategoryItem[] = rawCats.map((c, idx) => ({
    ...c,
    count: Math.max(0, Math.round(c.count)),
    pct: catSum > 0 ? Math.round((Math.max(0, c.count) * 100) / catSum) : defaultPcts[idx],
  }));
  if (catSum > 0) {
    const pctDiff = 100 - categories.reduce((s, c) => s + c.pct, 0);
    categories[0].pct = Math.max(0, categories[0].pct + pctDiff);
  }

  const rawTrend = api.trend ?? [];
  const baseHeatCurve = rawTrend.map((t) => Math.max(0, Number(t.total_heat_score ?? 0)));

  const rawRanking = (api.ranking ?? []).slice(0, 10);
  const maxHeat = Math.max(...rawRanking.map((r) => Number(r.total_heat_score ?? 0)), 1);
  const ranking: RepoRankItem[] = rawRanking.map((item, idx) => {
    const name = String(item.repo_name || `repo/item-${idx + 1}`);
    const rank = Number(item.rank_no || idx + 1);
    const prevRank = item.alt_rank_no != null ? Number(item.alt_rank_no) : rank;
    const heatScore = Math.round(Number(item.total_heat_score ?? 0));
    const starDelta = Math.max(0, Math.round(Number(item.star_events ?? 0)));
    const forkDelta = Math.max(0, Math.round(Number(item.fork_events ?? 0)));
    const prCount = Math.max(0, Math.round(Number(item.pr_events ?? 0)));
    const pushCount = Math.max(0, Math.round(Number(item.push_events ?? 0)));
    const prPush = prCount + pushCount;
    const language = String(item.language || 'Unknown');
    const summary =
      (item.description && item.description.trim()) ||
      (isEn
        ? `${language} repository · ${Number(item.total_events ?? 0).toLocaleString('en-US')} public events`
        : `${language} 开源项目 · 累计 ${Number(item.total_events ?? 0).toLocaleString('en-US')} 次公开协作事件`);
    return {
      id: name,
      rank,
      prevRank,
      name,
      url: String(item.repo_url || `https://github.com/${name}`),
      language,
      heatScore,
      barPct: maxHeat > 0 ? (heatScore / maxHeat) * 100 : 0,
      starDelta,
      forkDelta,
      prPush,
      prCount,
      pushCount,
      sparkline: buildSparkline(baseHeatCurve, name, 12),
      summary,
    };
  });

  const languages: LanguageItem[] = (api.languages ?? []).slice(0, 6).map((l) => ({
    language: String(l.language || 'Unknown'),
    stars: Math.max(0, Math.round(Number(l.primary_metric ?? l.total_stars ?? 0))),
    repos: Math.max(0, Math.round(Number(l.repo_count ?? 0))),
  }));

  const risingRepos: RisingRepoItem[] = (api.rising_repos ?? []).slice(0, 5).map((r, idx) => {
    const name = String(r.repo_name || `rising/repo-${idx + 1}`);
    const starsPerDay = Math.max(0, Math.round(Number(r.stars_per_day ?? 0)));
    return {
      id: name,
      name,
      url: String(r.repo_url || `https://github.com/${name}`),
      language: String(r.language || 'Unknown'),
      forkStarRatio: Number(r.fork_to_star_ratio ?? 0),
      starsPerDay,
      sparkline: buildRisingSparkline(starsPerDay, name),
    };
  });

  const topics: TopicItem[] = (api.topics ?? []).slice(0, 8).map((t) => ({
    tag: String(t.topic || 'open-source'),
    count: Math.max(0, Math.round(Number(t.repo_count ?? 0))),
    languages: Array.isArray(t.languages) ? t.languages.map(String) : [],
  }));

  const topRepo = ranking[0]?.name || 'GitHub Global';
  const trend = resampleTrend(rawTrend, topRepo, period, displayedEvents, totalHeatScore, botFiltered, locale);

  const flink = api.pipeline?.flink;
  const pipelineSummary = flink
    ? `Flink ${flink.job_state || flink.status || 'UNKNOWN'}${flink.completed_checkpoints ? ` · ${flink.completed_checkpoints} CP` : ''}`
    : undefined;

  return {
    period,
    botFiltered,
    sourceMode,
    updatedAt: api.meta?.updated_at || '',
    languageMetricLabel: period === 'daily' ? (isEn ? 'Total Stars' : 'Star 总量') : (isEn ? 'Heat Score' : '综合热度'),
    pipelineSummary,
    meta: {
      dateTag: formatDateTag(api.meta?.period_key, period, locale),
      periodLabel: text.periodLabel,
      leaderboardTitle: text.leaderboardTitle,
      trendTitle: text.trendTitle,
    },
    overview: {
      totalEvents: displayedEvents,
      totalHeatScore,
      heatDeltaPct: ov.heat_delta_pct != null ? Number(ov.heat_delta_pct) : null,
      activeRepos,
      activeRepoDeltaPct: ov.active_repo_delta_pct != null ? Number(ov.active_repo_delta_pct) : null,
      starForkTotal,
      botPct,
      humanEvents,
      botEvents,
    },
    ranking,
    categories,
    languages,
    risingRepos,
    topics,
    trend,
  };
}
