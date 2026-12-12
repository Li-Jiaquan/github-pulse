import type { Locale } from '../i18n';

export type PeriodKey = 'daily' | 'weekly' | 'monthly' | 'yearly';
export type DataSourceMode = 'live' | 'demo' | 'fallback';

export interface RepoRankItem {
  id: string;
  rank: number;
  prevRank: number;
  name: string;
  url: string;
  language: string;
  heatScore: number;
  barPct: number;
  starDelta: number;
  forkDelta: number;
  prPush: number;
  prCount: number;
  pushCount: number;
  sparkline: number[];
  summary: string;
}

export interface EventCategoryItem {
  id: string;
  name: string;
  sublabel: string;
  pct: number;
  count: number;
  color: string;
}

export interface LanguageItem {
  language: string;
  stars: number;
  repos: number;
}

export interface RisingRepoItem {
  id: string;
  name: string;
  url: string;
  language: string;
  forkStarRatio: number;
  starsPerDay: number;
  sparkline: number[];
}

export interface TopicItem {
  tag: string;
  count: number;
  languages: string[];
}

export interface TrendPoint {
  time: string;
  heatScore: number;
  eventVolume: number;
  topRepo: string;
  milestoneTitle?: string;
  milestoneNote?: string;
}

export interface PulseDataset {
  period: PeriodKey;
  botFiltered: boolean;
  sourceMode?: DataSourceMode;
  updatedAt?: string;
  languageMetricLabel?: string;
  pipelineSummary?: string;
  meta: {
    dateTag: string;
    periodLabel: string;
    leaderboardTitle: string;
    trendTitle: string;
  };
  overview: {
    totalEvents: number;
    totalHeatScore: number;
    heatDeltaPct: number | null;
    activeRepos: number;
    activeRepoDeltaPct: number | null;
    starForkTotal: number;
    botPct: number;
    humanEvents: number;
    botEvents: number;
  };
  ranking: RepoRankItem[];
  categories: EventCategoryItem[];
  languages: LanguageItem[];
  risingRepos: RisingRepoItem[];
  topics: TopicItem[];
  trend: TrendPoint[];
}

interface BaseRepoSeed {
  id: string;
  name: string;
  language: string;
  heat: number;
  star: number;
  fork: number;
  prPush: number;
  botBoost: number; // multiplier when botFiltered === false
  weeklyFactor: number;
  monthlyFactor: number;
  yearlyFactor: number;
  sparkline: number[];
  summary: string;
  summaryEn: string;
}

const REPO_SEEDS: BaseRepoSeed[] = [
  {
    id: 'deepseek-r1',
    name: 'deepseek-ai/DeepSeek-R1',
    language: 'Python',
    heat: 98420,
    star: 1842,
    fork: 312,
    prPush: 148,
    botBoost: 1.04,
    weeklyFactor: 6.1,
    monthlyFactor: 23.8,
    yearlyFactor: 168.0,
    sparkline: [32, 38, 45, 52, 60, 68, 72, 81, 86, 92, 96, 100],
    summary: '开源推理大模型权重与评估基准持续引发社区复现热潮',
    summaryEn: 'Open reasoning model weights and benchmarks driving intense community replication',
  },
  {
    id: 'apache-flink',
    name: 'apache/flink',
    language: 'Java',
    heat: 84190,
    star: 1204,
    fork: 284,
    prPush: 216,
    botBoost: 1.18,
    weeklyFactor: 6.4,
    monthlyFactor: 24.1,
    yearlyFactor: 175.0,
    sparkline: [44, 48, 51, 56, 62, 60, 67, 73, 78, 82, 84, 86],
    summary: 'Flink 2.3 流批一体状态后端与 Checkpointing 优化讨论活跃',
    summaryEn: 'Active discussions on Flink 2.3 unified stream-batch state backends and checkpointing',
  },
  {
    id: 'astral-uv',
    name: 'astral-sh/uv',
    language: 'Rust',
    heat: 79510,
    star: 1118,
    fork: 142,
    prPush: 134,
    botBoost: 1.09,
    weeklyFactor: 6.8,
    monthlyFactor: 26.5,
    yearlyFactor: 184.0,
    sparkline: [28, 34, 39, 44, 52, 58, 63, 66, 72, 76, 80, 84],
    summary: '极速 Python 包管理与虚拟环境工具，持续替代传统 pip 工作流',
    summaryEn: 'Ultra-fast Python package and environment manager replacing legacy pip workflows',
  },
  {
    id: 'vercel-nextjs',
    name: 'vercel/next.js',
    language: 'TypeScript',
    heat: 72340,
    star: 942,
    fork: 198,
    prPush: 189,
    botBoost: 1.32,
    weeklyFactor: 6.9,
    monthlyFactor: 27.2,
    yearlyFactor: 196.0,
    sparkline: [48, 50, 54, 58, 61, 65, 63, 68, 71, 74, 75, 78],
    summary: '全栈 React 框架，Canary 构建与自动化依赖更新 PR 密集',
    summaryEn: 'Full-stack React framework with dense canary builds and automated dependency PRs',
  },
  {
    id: 'ollama',
    name: 'ollama/ollama',
    language: 'Go',
    heat: 68900,
    star: 885,
    fork: 164,
    prPush: 112,
    botBoost: 1.07,
    weeklyFactor: 6.5,
    monthlyFactor: 25.8,
    yearlyFactor: 190.0,
    sparkline: [30, 35, 42, 46, 51, 55, 59, 64, 67, 70, 73, 76],
    summary: '本地大语言模型运行引擎，新增多模态与量化模型支持',
    summaryEn: 'Local LLM runtime expanding multimodal and quantized model support',
  },
  {
    id: 'rust-lang',
    name: 'rust-lang/rust',
    language: 'Rust',
    heat: 61240,
    star: 612,
    fork: 129,
    prPush: 245,
    botBoost: 1.46,
    weeklyFactor: 6.3,
    monthlyFactor: 25.2,
    yearlyFactor: 188.0,
    sparkline: [52, 55, 58, 56, 60, 64, 63, 66, 68, 70, 72, 74],
    summary: 'Rust 编译器主仓，bors/CI 合并队列在未过滤 Bot 时占比显著',
    summaryEn: 'Rust compiler repo where bors/CI merge queues surge when bot activity is included',
  },
  {
    id: 'langgraph',
    name: 'langchain-ai/langgraph',
    language: 'Python',
    heat: 57810,
    star: 584,
    fork: 118,
    prPush: 96,
    botBoost: 1.11,
    weeklyFactor: 5.9,
    monthlyFactor: 22.4,
    yearlyFactor: 152.0,
    sparkline: [22, 26, 31, 37, 42, 46, 51, 54, 58, 62, 64, 67],
    summary: '有状态多智能体编排图框架，Agent 工作流模板下载攀升',
    summaryEn: 'Stateful multi-agent orchestration framework seeing rising workflow adoption',
  },
  {
    id: 'vllm',
    name: 'vllm-project/vllm',
    language: 'Python',
    heat: 53420,
    star: 540,
    fork: 104,
    prPush: 128,
    botBoost: 1.22,
    weeklyFactor: 6.2,
    monthlyFactor: 24.4,
    yearlyFactor: 171.0,
    sparkline: [35, 38, 42, 44, 48, 51, 55, 57, 60, 62, 64, 66],
    summary: '高吞吐 LLM 推理服务引擎，PagedAttention 与多卡调度提交频繁',
    summaryEn: 'High-throughput LLM serving engine with rapid PagedAttention and multi-GPU commits',
  },
  {
    id: 'zed-editor',
    name: 'zed-industries/zed',
    language: 'Rust',
    heat: 48910,
    star: 492,
    fork: 68,
    prPush: 104,
    botBoost: 1.12,
    weeklyFactor: 5.7,
    monthlyFactor: 21.8,
    yearlyFactor: 149.0,
    sparkline: [24, 29, 32, 35, 39, 43, 45, 48, 51, 54, 57, 60],
    summary: 'GPU 加速多人协作代码编辑器，原生 AI 辅助能力持续迭代',
    summaryEn: 'GPU-accelerated collaborative code editor iterating rapidly on native AI workflows',
  },
  {
    id: 'mcp-servers',
    name: 'modelcontextprotocol/servers',
    language: 'TypeScript',
    heat: 45180,
    star: 468,
    fork: 92,
    prPush: 84,
    botBoost: 1.06,
    weeklyFactor: 7.4,
    monthlyFactor: 28.9,
    yearlyFactor: 144.0,
    sparkline: [18, 22, 27, 34, 41, 47, 52, 58, 64, 71, 77, 82],
    summary: 'MCP 官方工具服务器参考实现集合，生态接入贡献增速领先',
    summaryEn: 'Reference Model Context Protocol servers leading ecosystem contribution velocity',
  },
];

const PERIOD_CONFIG: Record<
  PeriodKey,
  {
    scale: number;
    dateTag: string;
    periodLabel: string;
    leaderboardTitle: string;
    trendTitle: string;
    heatDelta: number;
    repoDelta: number;
    xTimes: string[];
    milestones: Record<number, { title: string; note: string }>;
  }
> = {
  daily: {
    scale: 1,
    dateTag: '2026.12.07',
    periodLabel: '日榜',
    leaderboardTitle: '单日开源热榜',
    trendTitle: '单日热度走势',
    heatDelta: 14.8,
    repoDelta: 6.2,
    xTimes: ['00:00', '02:00', '04:00', '06:00', '08:00', '10:00', '12:00', '14:00', '16:00', '18:00', '20:00', '21:30', '22:45'],
    milestones: {
      0: { title: '00:00 首个窗口', note: 'Flink 每日窗口归零，亚太夜间提交启动' },
      4: { title: '08:00 亚太早间', note: '东亚开发者上线，Python/Rust 互动攀升' },
      8: { title: '16:00 跨区叠加', note: '欧洲与北美东岸工作流重叠，PR 密度激增' },
      12: { title: '22:45 收盘热度', note: 'DeepSeek-R1 与 MCP 生态拉升全站热度至日内高点' },
    },
  },
  weekly: {
    scale: 6.2,
    dateTag: '2026 · W50',
    periodLabel: '周榜',
    leaderboardTitle: '每周开源热榜',
    trendTitle: '每周热度走势',
    heatDelta: 19.4,
    repoDelta: 9.1,
    xTimes: ['周一 00', '周一 12', '周二 00', '周二 12', '周三 00', '周三 12', '周四 00', '周四 12', '周五 00', '周五 12', '周六 12', '周日 00', '周日 22'],
    milestones: {
      0: { title: '周一开盘', note: '工作日开源协作与版本发布重新启动' },
      4: { title: '周三发布日', note: '主流框架集中发布 Minor 版本，Star 集中爆发' },
      8: { title: '周五冲刺', note: 'CI 合并与 Release Tag 创周内峰值' },
      12: { title: '周日收官', note: '个人与黑马独立项目在周末持续发酵' },
    },
  },
  monthly: {
    scale: 24.5,
    dateTag: '2026.12',
    periodLabel: '月榜',
    leaderboardTitle: '月度开源热榜',
    trendTitle: '月度热度走势',
    heatDelta: 27.6,
    repoDelta: 12.4,
    xTimes: ['01日', '03日', '06日', '09日', '12日', '15日', '18日', '20日', '22日', '24日', '26日', '28日', '31日'],
    milestones: {
      0: { title: '月初基线', note: '月度统计周期开启，AI Agent 工具链领跑' },
      4: { title: '中旬跃升', note: '多个推理引擎与编辑器发布重大更新' },
      8: { title: '生态共振', note: 'MCP 与 Rust 工具链形成跨仓协作波峰' },
      12: { title: '月末高点', note: '全月累计互动与活跃仓库双双刷新纪录' },
    },
  },
  yearly: {
    scale: 180,
    dateTag: '2026',
    periodLabel: '年榜',
    leaderboardTitle: '年度开源热榜',
    trendTitle: '年度热度走势',
    heatDelta: 42.1,
    repoDelta: 18.7,
    xTimes: ['1月', '2月', '3月', '4月', '5月', '6月', '7月', '8月', '9月', '10月', '11月', '12月初', '12月末'],
    milestones: {
      0: { title: 'Q1 启航', note: '年初开源基础设施与本地模型热潮启动' },
      4: { title: 'Q2 加速', note: 'Rust 工具链与全栈框架贡献者规模翻倍' },
      8: { title: 'Q3 生态爆发', note: 'Agent 编排与标准协议成为年度主线' },
      12: { title: 'Q4 巅峰', note: '年底大模型与开发者工具齐头并进' },
    },
  },
};

const PERIOD_EN: Record<
  PeriodKey,
  {
    periodLabel: string;
    leaderboardTitle: string;
    trendTitle: string;
    xTimes: string[];
    milestones: Record<number, { title: string; note: string }>;
  }
> = {
  daily: {
    periodLabel: 'Daily',
    leaderboardTitle: 'Daily Leaderboard',
    trendTitle: 'Daily Momentum',
    xTimes: ['00:00', '02:00', '04:00', '06:00', '08:00', '10:00', '12:00', '14:00', '16:00', '18:00', '20:00', '21:30', '22:45'],
    milestones: {
      0: { title: '00:00 First Window', note: 'Flink daily window resets as APAC night commits begin' },
      4: { title: '08:00 APAC Morning', note: 'East Asia developers come online; Python & Rust activity climbs' },
      8: { title: '16:00 Cross-Region Peak', note: 'Europe & US East overlap, driving a surge in PR density' },
      12: { title: '22:45 Closing Surge', note: 'DeepSeek-R1 and MCP push platform heat to the intraday high' },
    },
  },
  weekly: {
    periodLabel: 'Weekly',
    leaderboardTitle: 'Weekly Leaderboard',
    trendTitle: 'Weekly Momentum',
    xTimes: ['Mon 00', 'Mon 12', 'Tue 00', 'Tue 12', 'Wed 00', 'Wed 12', 'Thu 00', 'Thu 12', 'Fri 00', 'Fri 12', 'Sat 12', 'Sun 00', 'Sun 22'],
    milestones: {
      0: { title: 'Mon Kickoff', note: 'Workweek open-source collaboration and releases resume' },
      4: { title: 'Wed Release Day', note: 'Major frameworks ship minor releases with concentrated stars' },
      8: { title: 'Fri Sprint', note: 'CI merges and release tags hit the weekly peak' },
      12: { title: 'Sun Wrap-Up', note: 'Indie and breakout repositories continue gaining traction' },
    },
  },
  monthly: {
    periodLabel: 'Monthly',
    leaderboardTitle: 'Monthly Leaderboard',
    trendTitle: 'Monthly Momentum',
    xTimes: ['D01', 'D03', 'D06', 'D09', 'D12', 'D15', 'D18', 'D20', 'D22', 'D24', 'D26', 'D28', 'D31'],
    milestones: {
      0: { title: 'Month Baseline', note: 'Monthly window opens with AI agent toolchains leading' },
      4: { title: 'Mid-Month Jump', note: 'Inference engines and editors ship major updates' },
      8: { title: 'Ecosystem Wave', note: 'MCP and Rust toolchains form a cross-repo activity crest' },
      12: { title: 'Month-End High', note: 'Cumulative interactions and active repos hit monthly records' },
    },
  },
  yearly: {
    periodLabel: 'Yearly',
    leaderboardTitle: 'Yearly Leaderboard',
    trendTitle: 'Yearly Momentum',
    xTimes: ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec 1', 'Dec 31'],
    milestones: {
      0: { title: 'Q1 Launch', note: 'Open infrastructure and local LLM momentum accelerates' },
      4: { title: 'Q2 Scale-Up', note: 'Rust tooling and full-stack contributors double in scale' },
      8: { title: 'Q3 Breakout', note: 'Agent orchestration and open protocols dominate the year' },
      12: { title: 'Q4 Peak', note: 'Foundation models and developer tools surge into year-end' },
    },
  },
};

export function buildPulseDataset(period: PeriodKey, botFiltered: boolean, locale: Locale = 'zh'): PulseDataset {
  const cfg = PERIOD_CONFIG[period];
  const enCfg = PERIOD_EN[period];
  const isEn = locale === 'en';
  const scale = cfg.scale;

  const humanEvents = Math.round(1_110_171 * scale);
  const botEvents = Math.round(174_749 * scale);
  const displayedEvents = botFiltered ? humanEvents : humanEvents + botEvents;
  const totalHeatScore = Math.round(2_946_510 * scale * (botFiltered ? 1 : 1.142));
  const activeRepos = Math.round(84_312 * Math.min(scale, 14.5) * (botFiltered ? 1 : 1.08));
  const starEvents = Math.round(241_890 * scale * (botFiltered ? 1 : 1.03));
  const forkEvents = Math.round(76_550 * scale * (botFiltered ? 1 : 1.05));
  const starForkTotal = starEvents + forkEvents;

  // Compute ranking with realistic period & bot-filter shifts
  const scored = REPO_SEEDS.map((seed) => {
    const periodFactor =
      period === 'daily'
        ? 1
        : period === 'weekly'
          ? seed.weeklyFactor
          : period === 'monthly'
            ? seed.monthlyFactor
            : seed.yearlyFactor;
    const botMult = botFiltered ? 1 : seed.botBoost;
    const heatScore = Math.round(seed.heat * periodFactor * botMult);
    const starDelta = Math.round(seed.star * periodFactor * (botFiltered ? 1 : 1.02));
    const forkDelta = Math.round(seed.fork * periodFactor * (botFiltered ? 1 : 1.04));
    const prPush = Math.round(seed.prPush * periodFactor * (botFiltered ? 1 : seed.botBoost * 1.25));
    const prCount = Math.round(prPush * 0.42);
    const pushCount = Math.max(1, prPush - prCount);
    return {
      seed,
      comparisonHeat: Math.round(seed.heat * periodFactor * (botFiltered ? seed.botBoost : 1)),
      heatScore,
      starDelta,
      forkDelta,
      prPush,
      prCount,
      pushCount,
    };
  });

  const comparison = scored.slice().sort((a, b) => b.comparisonHeat - a.comparisonHeat);
  scored.sort((a, b) => b.heatScore - a.heatScore);
  const maxHeat = scored[0]?.heatScore || 1;

  const ranking: RepoRankItem[] = scored.map((item, idx) => ({
    id: item.seed.id,
    rank: idx + 1,
    prevRank: comparison.indexOf(item) + 1,
    name: item.seed.name,
    url: `https://github.com/${item.seed.name}`,
    language: item.seed.language,
    heatScore: item.heatScore,
    barPct: (item.heatScore / maxHeat) * 100,
    starDelta: item.starDelta,
    forkDelta: item.forkDelta,
    prPush: item.prPush,
    prCount: item.prCount,
    pushCount: item.pushCount,
    sparkline: item.seed.sparkline,
    summary: isEn ? item.seed.summaryEn : item.seed.summary,
  }));

  // 5 Categories (Bot-unfiltered increases Code/Push & Collaboration CI)
  const catWeights = botFiltered
    ? [
        { id: 'engagement', name: isEn ? 'Engage' : '互动', sublabel: 'Star / Watch / Fork', pct: 34, color: '#fb6a39' },
        { id: 'code', name: isEn ? 'Code' : '代码', sublabel: 'Push / Commit', pct: 29, color: '#b9d9ff' },
        { id: 'collab', name: isEn ? 'Collab' : '协作', sublabel: 'PR / Issue / Review', pct: 24, color: '#8cd5ae' },
        { id: 'release', name: isEn ? 'Release' : '发布', sublabel: 'Release / Tag', pct: 8, color: '#f6ca71' },
        { id: 'other', name: isEn ? 'Other' : '其他', sublabel: 'Wiki / Member', pct: 5, color: '#d8c8fa' },
      ]
    : [
        { id: 'engagement', name: isEn ? 'Engage' : '互动', sublabel: 'Star / Watch / Fork', pct: 28, color: '#fb6a39' },
        { id: 'code', name: isEn ? 'Code' : '代码', sublabel: 'Push / Commit (+CI)', pct: 36, color: '#b9d9ff' },
        { id: 'collab', name: isEn ? 'Collab' : '协作', sublabel: 'PR / Issue / Bot', pct: 25, color: '#8cd5ae' },
        { id: 'release', name: isEn ? 'Release' : '发布', sublabel: 'Release / Tag', pct: 7, color: '#f6ca71' },
        { id: 'other', name: isEn ? 'Other' : '其他', sublabel: 'Wiki / Member', pct: 4, color: '#d8c8fa' },
      ];

  const categories: EventCategoryItem[] = catWeights.map((c) => ({
    ...c,
    count: Math.round((displayedEvents * c.pct) / 100),
  }));

  categories[0].count += displayedEvents - categories.reduce((sum, item) => sum + item.count, 0);

  // Languages
  const langBase = [
    { language: 'Python', stars: 94210, repos: 28410 },
    { language: 'TypeScript', stars: 68450, repos: 19820 },
    { language: 'Rust', stars: 52180, repos: 11240 },
    { language: 'Go', stars: 41900, repos: 10650 },
    { language: 'Java', stars: 33120, repos: 8420 },
    { language: 'C++', stars: 24840, repos: 5772 },
  ];
  const languages: LanguageItem[] = langBase.map((l) => {
    const stars = Math.round(l.stars * scale * (botFiltered ? 1 : 1.04));
    const repos = Math.round(l.repos * Math.min(scale, 12));
    return {
      language: l.language,
      stars,
      repos,
    };
  });

  // Rising Stars
  const risingRepos: RisingRepoItem[] = [
    {
      id: 'browser-use',
      name: 'browser-use/browser-use',
      url: 'https://github.com/browser-use/browser-use',
      language: 'Python',
      forkStarRatio: 0.14,
      starsPerDay: Math.round(520 * (period === 'daily' ? 1 : period === 'weekly' ? 1.08 : 0.96)),
      sparkline: [120, 165, 148, 205, 182, 371, 520],
    },
    {
      id: 'openhands',
      name: 'all-hands-ai/OpenHands',
      url: 'https://github.com/All-Hands-AI/OpenHands',
      language: 'Python',
      forkStarRatio: 0.18,
      starsPerDay: Math.round(448 * (period === 'daily' ? 1 : period === 'weekly' ? 1.05 : 0.94)),
      sparkline: [140, 312, 284, 352, 301, 414, 448],
    },
    {
      id: 'cline',
      name: 'cline/cline',
      url: 'https://github.com/cline/cline',
      language: 'TypeScript',
      forkStarRatio: 0.12,
      starsPerDay: Math.round(392 * (period === 'daily' ? 1 : period === 'weekly' ? 1.12 : 1.02)),
      sparkline: [110, 215, 161, 338, 287, 415, 392],
    },
    {
      id: 'hyperswitch',
      name: 'juspay/hyperswitch',
      url: 'https://github.com/juspay/hyperswitch',
      language: 'Rust',
      forkStarRatio: 0.11,
      starsPerDay: Math.round(315 * (period === 'daily' ? 1 : period === 'weekly' ? 1.04 : 0.98)),
      sparkline: [95, 241, 285, 278, 298, 292, 315],
    },
    {
      id: 'pathway',
      name: 'pathwaycom/pathway',
      url: 'https://github.com/pathwaycom/pathway',
      language: 'Python',
      forkStarRatio: 0.09,
      starsPerDay: Math.round(284 * (period === 'daily' ? 1 : period === 'weekly' ? 1.02 : 0.95)),
      sparkline: [80, 133, 92, 115, 209, 188, 284],
    },
  ];

  for (const repo of risingRepos) {
    const baseline = repo.sparkline[repo.sparkline.length - 1];
    repo.sparkline = repo.sparkline.map(value => Math.round(value * repo.starsPerDay / baseline));
  }

  // Topics
  const topics: TopicItem[] = [
    { tag: 'ai-agent', count: Math.round(148 * Math.min(scale, 6)), languages: ['Python', 'TypeScript'] },
    { tag: 'llm', count: Math.round(132 * Math.min(scale, 6)), languages: ['Python', 'C++', 'Go'] },
    { tag: 'mcp', count: Math.round(94 * Math.min(scale, 6)), languages: ['TypeScript', 'Python'] },
    { tag: 'rust', count: Math.round(87 * Math.min(scale, 6)), languages: ['Rust'] },
    { tag: 'flink', count: Math.round(63 * Math.min(scale, 6)), languages: ['Java', 'Python'] },
    { tag: 'kafka', count: Math.round(58 * Math.min(scale, 6)), languages: ['Java', 'Go'] },
    { tag: 'rag', count: Math.round(51 * Math.min(scale, 6)), languages: ['Python'] },
    { tag: 'typescript', count: Math.round(49 * Math.min(scale, 6)), languages: ['TypeScript'] },
  ];

  // 13-point Trend Curve
  const heatCurveBase =
    period === 'daily'
      ? [18, 25, 31, 40, 49, 58, 63, 74, 80, 88, 93, 97, 100]
      : period === 'weekly'
        ? [22, 28, 36, 44, 58, 64, 70, 76, 86, 88, 92, 94, 100]
        : period === 'monthly'
          ? [16, 22, 29, 35, 48, 54, 62, 71, 79, 84, 90, 95, 100]
          : [14, 19, 26, 33, 44, 51, 59, 68, 76, 83, 89, 96, 100];

  // Independent sample volumes for each reporting interval. The buckets sum to the selected total.
  const weights = {
    daily: [1, 4, 3, 5, 10, 11, 7, 9, 14, 11, 13, 8, 4],
    weekly: [2, 8, 4, 12, 11, 8, 9, 6, 14, 10, 8, 3, 5],
    monthly: [4, 7, 8, 4, 12, 7, 8, 6, 14, 8, 5, 10, 7],
    yearly: [5, 7, 6, 9, 12, 7, 5, 8, 13, 8, 9, 7, 4],
  }[period];
  const portions = weights.map(weight => Math.round(displayedEvents * weight / 100));
  portions[portions.length - 1] += displayedEvents - portions.reduce((a, b) => a + b, 0);
  const topReposBySlot = [
    'apache/flink',
    'rust-lang/rust',
    'ollama/ollama',
    'astral-sh/uv',
    'deepseek-ai/DeepSeek-R1',
    'deepseek-ai/DeepSeek-R1',
    'vercel/next.js',
    'langchain-ai/langgraph',
    'vercel/next.js',
    'vllm-project/vllm',
    'astral-sh/uv',
    'modelcontextprotocol/servers',
    'deepseek-ai/DeepSeek-R1',
  ];

  const xTimes = isEn ? enCfg.xTimes : cfg.xTimes;
  const milestones = isEn ? enCfg.milestones : cfg.milestones;
  const trend: TrendPoint[] = xTimes.map((time, idx) => {
    const m = milestones[idx];
    return {
      time,
      heatScore: Math.round((totalHeatScore * heatCurveBase[idx]) / 100),
      eventVolume: portions[idx],
      topRepo: topReposBySlot[idx] || 'deepseek-ai/DeepSeek-R1',
      milestoneTitle: m?.title,
      milestoneNote: m?.note,
    };
  });

  return {
    period,
    botFiltered,
    meta: {
      dateTag: cfg.dateTag,
      periodLabel: isEn ? enCfg.periodLabel : cfg.periodLabel,
      leaderboardTitle: isEn ? enCfg.leaderboardTitle : cfg.leaderboardTitle,
      trendTitle: isEn ? enCfg.trendTitle : cfg.trendTitle,
    },
    overview: {
      totalEvents: displayedEvents,
      totalHeatScore,
      heatDeltaPct: cfg.heatDelta,
      activeRepos,
      activeRepoDeltaPct: cfg.repoDelta,
      starForkTotal,
      botPct: 13.6,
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
