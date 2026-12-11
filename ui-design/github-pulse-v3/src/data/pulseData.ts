export type PeriodKey = 'daily' | 'weekly' | 'monthly' | 'yearly';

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
  dotClass: string;
}

export interface LanguageItem {
  language: string;
  stars: number;
  repos: number;
  starPct: number;
  repoPct: number;
  accent?: boolean;
}

export interface RisingRepoItem {
  id: string;
  name: string;
  url: string;
  language: string;
  forkStarRatio: number;
  starsPerDay: number;
  hot: boolean;
  sparkline: number[];
}

export interface TopicItem {
  tag: string;
  count: number;
  languages: string[];
  tone: 'accent' | 'secondary' | 'neutral';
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
  meta: {
    dateTag: string;
    periodLabel: string;
    heroPrefix: string;
    leaderboardTitle: string;
    leaderboardSubtitle: string;
    trendTitle: string;
    resetNote: string;
    partitionTag: string;
    dedupHitRate: number;
  };
  overview: {
    totalEvents: number;
    totalHeatScore: number;
    heatDeltaPct: number;
    activeRepos: number;
    activeRepoDeltaPct: number;
    starForkTotal: number;
    starShort: string;
    forkShort: string;
    humanPct: number;
    botPct: number;
    humanEvents: number;
    botEvents: number;
    totalShort: string;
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
  },
];

const PERIOD_CONFIG: Record<
  PeriodKey,
  {
    scale: number;
    dateTag: string;
    periodLabel: string;
    heroPrefix: string;
    leaderboardTitle: string;
    leaderboardSubtitle: string;
    trendTitle: string;
    resetNote: string;
    partitionTag: string;
    heatDelta: number;
    repoDelta: number;
    xTimes: string[];
    milestones: Record<number, { title: string; note: string }>;
  }
> = {
  daily: {
    scale: 1,
    dateTag: '2026-12-07 · UTC+8 · 实时流式观测',
    periodLabel: '实时日榜',
    heroPrefix: '今天，全球开发者在 GitHub 留下了',
    leaderboardTitle: '今日实时热榜 Top 10',
    leaderboardSubtitle: '每 5 分钟刷新一次 · 按 heat_weight 综合加权排序',
    trendTitle: '24 小时实时热度与事件走势',
    resetNote: '00:00 UTC+8 重置',
    partitionTag: 'dt=12-07 / hr=22',
    heatDelta: 14.8,
    repoDelta: 6.2,
    xTimes: ['00:00', '02:00', '04:00', '06:00', '08:00', '10:00', '12:00', '14:00', '16:00', '18:00', '20:00', '21:30', '22:45'],
    milestones: {
      0: { title: '00:00 重置基线', note: 'Flink 每日窗口归零，亚太夜间提交启动' },
      4: { title: '08:00 亚太早高峰', note: '东亚开发者上线，Python/Rust 互动攀升' },
      8: { title: '16:00 跨区叠加', note: '欧洲与北美东岸工作流重叠，PR 密度激增' },
      12: { title: '22:45 最新峰值', note: 'DeepSeek-R1 与 MCP 生态拉升全站热度至日内高点' },
    },
  },
  weekly: {
    scale: 6.2,
    dateTag: '2026-W50 · Spark 离线周汇总',
    periodLabel: '周榜',
    heroPrefix: '本周，全球开发者在 GitHub 留下了',
    leaderboardTitle: '本周热度总榜 Top 10',
    leaderboardSubtitle: 'Spark 4.3.0 ISO 自然周汇总 · 按周累计 heat_weight 排序',
    trendTitle: '近 7 日热度与事件走势',
    resetNote: '每周一 00:00 归档',
    partitionTag: 'wk=2026-W50',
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
    dateTag: '2026-12 · Spark 月度周期汇总',
    periodLabel: '月榜',
    heroPrefix: '本月，全球开发者在 GitHub 留下了',
    leaderboardTitle: '本月热度总榜 Top 10',
    leaderboardSubtitle: 'Spark 4.3.0 自然月汇总 · 跨 30 日去重加权',
    trendTitle: '本月热度与事件走势',
    resetNote: '每月 1 日 00:00 归档',
    partitionTag: 'mo=2026-12',
    heatDelta: 27.6,
    repoDelta: 12.4,
    xTimes: ['01日', '03日', '06日', '09日', '12日', '15日', '18日', '20日', '22日', '24日', '26日', '28日', '30日'],
    milestones: {
      0: { title: '月初基线', note: '月度统计周期开启，AI Agent 工具链领跑' },
      4: { title: '中旬跃升', note: '多个推理引擎与编辑器发布重大更新' },
      8: { title: '生态共振', note: 'MCP 与 Rust 工具链形成跨仓协作波峰' },
      12: { title: '月末高点', note: '全月累计互动与活跃仓库双双刷新纪录' },
    },
  },
  yearly: {
    scale: 180,
    dateTag: '2026 年度 · Hive/Spark 全年归档',
    periodLabel: '年榜',
    heroPrefix: '今年，全球开发者在 GitHub 留下了',
    leaderboardTitle: '年度开源热榜 Top 10',
    leaderboardSubtitle: 'Hive 4.2.1 全年离线汇总 · 年度最具动能项目',
    trendTitle: '年度热度与事件走势',
    resetNote: '每年 01-01 归档',
    partitionTag: 'yr=2026',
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

function formatCompact(n: number): string {
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(2)}M`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`;
  return String(n);
}

export function buildPulseDataset(period: PeriodKey, botFiltered: boolean): PulseDataset {
  const cfg = PERIOD_CONFIG[period];
  const scale = cfg.scale;

  // Base counts from github_pulse2.0.html for daily
  const rawTotalEvents = Math.round(1_284_920 * scale);
  const humanEvents = Math.round(1_110_171 * scale);
  const botEvents = Math.round(174_749 * scale);
  const displayedEvents = botFiltered ? rawTotalEvents : Math.round(rawTotalEvents * 1.136);
  const totalHeatScore = Math.round(2_946_510 * scale * (botFiltered ? 1 : 1.142));
  const activeRepos = Math.round(84_312 * Math.min(scale, 14.5) * (botFiltered ? 1 : 1.08));
  const starEvents = Math.round(241_890 * scale * (botFiltered ? 1 : 1.03));
  const forkEvents = Math.round(76_550 * scale * (botFiltered ? 1 : 1.05));
  const starForkTotal = starEvents + forkEvents;

  // Compute ranking with realistic period & bot-filter shifts
  const scored = REPO_SEEDS.map((seed, baseIdx) => {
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
      baseRank: baseIdx + 1,
      heatScore,
      starDelta,
      forkDelta,
      prPush,
      prCount,
      pushCount,
    };
  });

  scored.sort((a, b) => b.heatScore - a.heatScore);
  const maxHeat = scored[0]?.heatScore || 1;

  const ranking: RepoRankItem[] = scored.map((item, idx) => ({
    id: item.seed.id,
    rank: idx + 1,
    prevRank: item.baseRank,
    name: item.seed.name,
    url: `https://github.com/${item.seed.name}`,
    language: item.seed.language,
    heatScore: item.heatScore,
    barPct: Math.max(38, Math.round((item.heatScore / maxHeat) * 100)),
    starDelta: item.starDelta,
    forkDelta: item.forkDelta,
    prPush: item.prPush,
    prCount: item.prCount,
    pushCount: item.pushCount,
    sparkline: item.seed.sparkline,
    summary: item.seed.summary,
  }));

  // 5 Categories (Bot-unfiltered increases Code/Push & Collaboration CI)
  const catWeights = botFiltered
    ? [
        { id: 'engagement', name: '互动', sublabel: 'Star / Watch / Fork', pct: 34, color: '#000000', dotClass: 'bg-primary' },
        { id: 'code', name: '代码', sublabel: 'Push / Commit', pct: 29, color: '#006e2d', dotClass: 'bg-secondary' },
        { id: 'collab', name: '协作', sublabel: 'PR / Issue / Review', pct: 24, color: '#e45405', dotClass: 'bg-on-tertiary-container' },
        { id: 'release', name: '发布', sublabel: 'Release / Tag', pct: 8, color: '#77767b', dotClass: 'bg-outline' },
        { id: 'other', name: '其他', sublabel: 'Wiki / Member', pct: 5, color: '#c8c5cb', dotClass: 'bg-outline-variant' },
      ]
    : [
        { id: 'engagement', name: '互动', sublabel: 'Star / Watch / Fork', pct: 28, color: '#000000', dotClass: 'bg-primary' },
        { id: 'code', name: '代码', sublabel: 'Push / Commit (+CI)', pct: 36, color: '#006e2d', dotClass: 'bg-secondary' },
        { id: 'collab', name: '协作', sublabel: 'PR / Issue / Bot', pct: 25, color: '#e45405', dotClass: 'bg-on-tertiary-container' },
        { id: 'release', name: '发布', sublabel: 'Release / Tag', pct: 7, color: '#77767b', dotClass: 'bg-outline' },
        { id: 'other', name: '其他', sublabel: 'Wiki / Member', pct: 4, color: '#c8c5cb', dotClass: 'bg-outline-variant' },
      ];

  const categories: EventCategoryItem[] = catWeights.map((c) => ({
    ...c,
    count: Math.round((displayedEvents * c.pct) / 100),
  }));

  // Languages
  const langBase = [
    { language: 'Python', stars: 94210, repos: 28410, accent: false },
    { language: 'TypeScript', stars: 68450, repos: 19820, accent: false },
    { language: 'Rust', stars: 52180, repos: 11240, accent: true },
    { language: 'Go', stars: 41900, repos: 10650, accent: false },
    { language: 'Java', stars: 33120, repos: 8420, accent: false },
    { language: 'C++', stars: 24840, repos: 5772, accent: false },
  ];
  const languages: LanguageItem[] = langBase.map((l) => {
    const stars = Math.round(l.stars * scale * (botFiltered ? 1 : 1.04));
    const repos = Math.round(l.repos * Math.min(scale, 12));
    return {
      language: l.language,
      stars,
      repos,
      starPct: Math.round((l.stars / 94210) * 92),
      repoPct: Math.round((l.repos / 28410) * 94),
      accent: l.accent,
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
      hot: true,
      sparkline: [120, 180, 240, 310, 390, 460, 520],
    },
    {
      id: 'openhands',
      name: 'all-hands-ai/OpenHands',
      url: 'https://github.com/All-Hands-AI/OpenHands',
      language: 'Python',
      forkStarRatio: 0.18,
      starsPerDay: Math.round(448 * (period === 'daily' ? 1 : period === 'weekly' ? 1.05 : 0.94)),
      hot: true,
      sparkline: [140, 190, 230, 280, 340, 410, 448],
    },
    {
      id: 'cline',
      name: 'cline/cline',
      url: 'https://github.com/cline/cline',
      language: 'TypeScript',
      forkStarRatio: 0.12,
      starsPerDay: Math.round(392 * (period === 'daily' ? 1 : period === 'weekly' ? 1.12 : 1.02)),
      hot: false,
      sparkline: [110, 155, 200, 245, 295, 350, 392],
    },
    {
      id: 'hyperswitch',
      name: 'juspay/hyperswitch',
      url: 'https://github.com/juspay/hyperswitch',
      language: 'Rust',
      forkStarRatio: 0.11,
      starsPerDay: Math.round(315 * (period === 'daily' ? 1 : period === 'weekly' ? 1.04 : 0.98)),
      hot: false,
      sparkline: [95, 130, 162, 198, 240, 282, 315],
    },
    {
      id: 'pathway',
      name: 'pathwaycom/pathway',
      url: 'https://github.com/pathwaycom/pathway',
      language: 'Python',
      forkStarRatio: 0.09,
      starsPerDay: Math.round(284 * (period === 'daily' ? 1 : period === 'weekly' ? 1.02 : 0.95)),
      hot: false,
      sparkline: [80, 110, 145, 175, 210, 250, 284],
    },
  ];

  // Topics
  const topics: TopicItem[] = [
    { tag: 'ai-agent', count: Math.round(148 * Math.min(scale, 6)), languages: ['Python', 'TypeScript'], tone: 'accent' },
    { tag: 'llm', count: Math.round(132 * Math.min(scale, 6)), languages: ['Python', 'C++', 'Go'], tone: 'accent' },
    { tag: 'mcp', count: Math.round(94 * Math.min(scale, 6)), languages: ['TypeScript', 'Python'], tone: 'secondary' },
    { tag: 'rust', count: Math.round(87 * Math.min(scale, 6)), languages: ['Rust'], tone: 'neutral' },
    { tag: 'flink', count: Math.round(63 * Math.min(scale, 6)), languages: ['Java', 'Python'], tone: 'neutral' },
    { tag: 'kafka', count: Math.round(58 * Math.min(scale, 6)), languages: ['Java', 'Go'], tone: 'neutral' },
    { tag: 'rag', count: Math.round(51 * Math.min(scale, 6)), languages: ['Python'], tone: 'neutral' },
    { tag: 'typescript', count: Math.round(49 * Math.min(scale, 6)), languages: ['TypeScript'], tone: 'neutral' },
  ];

  // 13-point Trend Curve
  const heatCurveBase =
    period === 'daily'
      ? [18, 25, 31, 40, 49, 58, 63, 74, 80, 88, 93, 97, 100]
      : period === 'weekly'
        ? [22, 28, 36, 44, 58, 64, 70, 76, 86, 92, 88, 94, 100]
        : period === 'monthly'
          ? [16, 22, 29, 35, 48, 54, 62, 71, 79, 84, 90, 95, 100]
          : [14, 19, 26, 33, 44, 51, 59, 68, 76, 83, 89, 96, 100];

  const volCurveBase = heatCurveBase.map((v, i) => Math.max(10, Math.round(v * 0.78 - (i % 2 === 0 ? 2 : 0))));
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

  const trend: TrendPoint[] = cfg.xTimes.map((time, idx) => {
    const m = cfg.milestones[idx];
    return {
      time,
      heatScore: Math.round((totalHeatScore * heatCurveBase[idx]) / 100),
      eventVolume: Math.round((displayedEvents * volCurveBase[idx]) / 100),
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
      periodLabel: cfg.periodLabel,
      heroPrefix: cfg.heroPrefix,
      leaderboardTitle: cfg.leaderboardTitle,
      leaderboardSubtitle: cfg.leaderboardSubtitle,
      trendTitle: cfg.trendTitle,
      resetNote: cfg.resetNote,
      partitionTag: cfg.partitionTag,
      dedupHitRate: botFiltered ? 99.8 : 96.4,
    },
    overview: {
      totalEvents: displayedEvents,
      totalHeatScore,
      heatDeltaPct: cfg.heatDelta,
      activeRepos,
      activeRepoDeltaPct: cfg.repoDelta,
      starForkTotal,
      starShort: formatCompact(starEvents),
      forkShort: formatCompact(forkEvents),
      humanPct: 86.4,
      botPct: 13.6,
      humanEvents,
      botEvents,
      totalShort: formatCompact(displayedEvents),
    },
    ranking,
    categories,
    languages,
    risingRepos,
    topics,
    trend,
  };
}
