import { useMemo, useRef, useState } from 'react';
import type { PulseDataset } from '../data/pulseData';
import type { ECharts, EChartsCoreOption } from '../lib/echarts';
import { SWISS_TOOLTIP_BASE } from '../lib/echarts';
import { RollingNumber } from './AnimatedNumber';
import { FlinkSieveP5 } from './FlinkSieveP5';
import { EChartBox } from './EChartBox';

interface SignalNoiseSectionProps {
  dataset: PulseDataset;
  signalBeat: number;
  reducedMotion: boolean;
}

const BEATS = [
  {
    id: 'signal-beat-0',
    tag: 'STEP 01 · 原始流涌入',
    title: '每秒数千条 GitHub 事件涌入 Kafka',
    body: 'Star、Fork、Push、PR 与 CI 自动化脚本混杂在同一条事件流中。如果不做识别，高频构建机器人的提交会迅速淹没真实开发者的关注信号。',
    accent: 'text-primary',
  },
  {
    id: 'signal-beat-1',
    tag: 'STEP 02 · Flink 毫秒级降噪',
    title: '状态窗口精准隔离 13.6% Bot 噪声',
    body: 'Flink 2.3.1 在毫秒级窗口内执行 actor 模式匹配与事件 ID 状态去重，将 dependabot、github-actions 等自动化流量隔离到独立通道，只保留人类开发者的真实行为。',
    accent: 'text-secondary',
  },
  {
    id: 'signal-beat-2',
    tag: 'STEP 03 · 五维语义拆解',
    title: '从原始日志提炼五类高价值信号',
    body: '清洗后的有效事件按行为语义归入「互动 / 代码 / 协作 / 发布 / 其他」五个维度，再按 heat_weight 加权汇入实时热榜。',
    accent: 'text-accent-text',
  },
];

export function SignalNoiseSection({
  dataset,
  signalBeat,
  reducedMotion,
}: SignalNoiseSectionProps) {
  const [manualBeat, setManualBeat] = useState<number | null>(null);
  const [hoveredCat, setHoveredCat] = useState<string | null>(null);
  const donutChartRef = useRef<ECharts | null>(null);

  const activeBeat = manualBeat !== null ? manualBeat : signalBeat;
  const { overview, categories, meta, botFiltered } = dataset;

  const activeCatObj = hoveredCat ? categories.find((c) => c.id === hoveredCat) : null;

  // ECharts Option 1: Human vs Bot Stacked Horizontal Bar
  const splitBarOption = useMemo<EChartsCoreOption>(
    () => ({
      animationDuration: 650,
      animationDurationUpdate: 500,
      grid: { left: 0, right: 0, top: 6, bottom: 6 },
      tooltip: {
        ...SWISS_TOOLTIP_BASE,
        trigger: 'item',
        confine: true,
        formatter: (params: unknown) => {
          const p = params as { seriesName?: string; value?: number };
          const isHuman = p.seriesName === '人类开发者';
          const count = isHuman ? overview.humanEvents : overview.botEvents;
          return `<div style="font-size:11px;line-height:1.5"><strong>${p.seriesName}</strong><br/>占比：<strong>${p.value}%</strong> · ${count.toLocaleString('en-US')} 次事件</div>`;
        },
      },
      xAxis: { type: 'value', max: 100, show: false },
      yAxis: { type: 'category', data: ['占比'], show: false },
      series: [
        {
          name: '人类开发者',
          type: 'bar',
          stack: 'total',
          barWidth: 16,
          data: [overview.humanPct],
          itemStyle: {
            color: '#000000',
            borderRadius: [8, 0, 0, 8],
          },
        },
        {
          name: 'Bot 机器人',
          type: 'bar',
          stack: 'total',
          barWidth: 16,
          data: [overview.botPct],
          itemStyle: {
            color: botFiltered ? '#c8c5cb' : '#e45405',
            borderRadius: [0, 8, 8, 0],
          },
        },
      ],
    }),
    [overview.humanPct, overview.botPct, overview.humanEvents, overview.botEvents, botFiltered]
  );

  // ECharts Option 2: Interactive 5-Category Donut Chart
  const donutOption = useMemo<EChartsCoreOption>(
    () => ({
      animationDuration: 750,
      animationDurationUpdate: 550,
      animationEasing: 'cubicOut',
      tooltip: {
        ...SWISS_TOOLTIP_BASE,
        trigger: 'item',
        confine: true,
        formatter: (params: unknown) => {
          const p = params as { name?: string; value?: number; data?: { count?: number; sublabel?: string } };
          const cnt = p.data?.count?.toLocaleString('en-US') ?? '';
          const sub = p.data?.sublabel ?? '';
          return `<div style="font-size:11px;line-height:1.5"><strong>${p.name}</strong> <span style="color:#77767b">(${sub})</span><br/>占比：<strong>${p.value}%</strong> · ${cnt} 次</div>`;
        },
      },
      series: [
        {
          name: '事件分类',
          type: 'pie',
          radius: ['60%', '84%'],
          center: ['50%', '50%'],
          padAngle: 2,
          avoidLabelOverlap: false,
          label: { show: false },
          labelLine: { show: false },
          emphasis: {
            scale: true,
            scaleSize: 5,
          },
          itemStyle: {
            borderRadius: 4,
          },
          data: categories.map((c) => ({
            id: c.id,
            name: c.name,
            value: c.pct,
            count: c.count,
            sublabel: c.sublabel,
            itemStyle: { color: c.color },
          })),
        },
      ],
    }),
    [categories]
  );

  const handleLegendEnter = (catId: string, dataIndex: number) => {
    setHoveredCat(catId);
    const chart = donutChartRef.current;
    if (chart && !chart.isDisposed()) {
      chart.dispatchAction({ type: 'highlight', seriesIndex: 0, dataIndex });
    }
  };

  const handleLegendLeave = (dataIndex: number) => {
    setHoveredCat(null);
    const chart = donutChartRef.current;
    if (chart && !chart.isDisposed()) {
      chart.dispatchAction({ type: 'downplay', seriesIndex: 0, dataIndex });
    }
  };

  const jumpToBeat = (idx: number) => {
    setManualBeat(idx);
    const el = document.getElementById(BEATS[idx].id);
    if (el) {
      el.scrollIntoView({ behavior: reducedMotion ? 'auto' : 'smooth', block: 'center' });
    }
    window.setTimeout(() => setManualBeat(null), 900);
  };

  return (
    <section
      id="chapter-02"
      className="story-chapter max-w-5xl mx-auto px-4 sm:px-6 py-20 border-b border-outline-variant/60"
    >
      <div className="mb-10">
        <div className="font-label text-xs text-secondary font-semibold tracking-wide mb-2">
          02 / 信号与降噪 · 滚动叙事
        </div>
        <h2 className="font-headline text-2xl sm:text-3xl font-bold tracking-tight text-on-surface">
          谁在真正驱动榜单变化？
        </h2>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-12 gap-8 lg:gap-10 items-start">
        {/* Left: 3 Scroll-Driven Narrative Beats */}
        <div className="lg:col-span-5 flex flex-col gap-5 lg:gap-8">
          {BEATS.map((b, idx) => {
            const isActive = activeBeat === idx;
            return (
              <article
                key={b.id}
                id={b.id}
                onClick={() => jumpToBeat(idx)}
                className={`cursor-pointer rounded-xl p-5 sm:p-6 border transition-all duration-300 lg:min-h-[230px] flex flex-col justify-between ${
                  isActive
                    ? 'telemetry-surface border-primary opacity-100'
                    : 'bg-surface-container-low/55 border-outline-variant/60 opacity-65 hover:opacity-90'
                }`}
              >
                <div>
                  <div className={`font-label text-[11px] font-semibold tracking-wide ${b.accent}`}>
                    {b.tag}
                  </div>
                  <h3 className="mt-2 font-headline text-lg font-bold text-on-surface leading-snug">
                    {b.title}
                  </h3>
                  <p className="mt-2.5 text-sm text-on-surface-variant leading-relaxed">{b.body}</p>
                </div>

                {idx === 1 && (
                  <div className="mt-4 pt-3.5 border-t border-outline-variant/60 grid grid-cols-2 gap-3 font-label text-xs">
                    <div>
                      <div className="text-[11px] text-on-surface-variant">去重命中率</div>
                      <div className="font-semibold text-secondary tabular-nums mt-0.5">
                        <RollingNumber value={meta.dedupHitRate} decimals={1} suffix="%" />
                      </div>
                    </div>
                    <div>
                      <div className="text-[11px] text-on-surface-variant">当前分区</div>
                      <div className="font-semibold text-on-surface tabular-nums mt-0.5">
                        {meta.partitionTag}
                      </div>
                    </div>
                  </div>
                )}
              </article>
            );
          })}
        </div>

        {/* Right: Pinned Scrollytelling Visual Stage */}
        <div className="lg:col-span-7 lg:sticky lg:top-20 flex flex-col gap-5">
          {/* p5.js Real-time Stream & Sieve Stage */}
          <div className="telemetry-surface border border-outline-variant rounded-xl p-5 flex flex-col gap-3">
            <div className="flex items-center justify-between gap-2">
              <div className="flex items-center gap-2 min-w-0">
                <span className="w-2 h-2 rounded-full bg-secondary shrink-0" />
                <h3 className="text-sm font-headline font-semibold text-on-surface truncate">
                  Flink 流式分拣实时模拟 (p5.js)
                </h3>
              </div>
              <span className="font-label text-[11px] px-2 py-0.5 rounded bg-surface-container-low border border-outline-variant/60 text-on-surface whitespace-nowrap shrink-0">
                {activeBeat === 0
                  ? '阶段 1/3 · 原始涌入'
                  : activeBeat === 1
                    ? '阶段 2/3 · Bot 过滤闸门'
                    : '阶段 3/3 · 五维分类通道'}
              </span>
            </div>

            <FlinkSieveP5
              beat={activeBeat}
              botFiltered={botFiltered}
              reducedMotion={reducedMotion}
            />
          </div>

          {/* Card A: Human vs Bot Split (ECharts Stacked Bar) */}
          <div
            className={`telemetry-surface border rounded-xl p-5 flex flex-col gap-3.5 transition-colors duration-300 ${
              activeBeat === 1 ? 'border-primary' : 'border-outline-variant'
            }`}
          >
            <div className="flex items-center justify-between">
              <h3 className="text-sm font-headline font-semibold text-on-surface">
                人类开发者 vs Bot 活跃对比
              </h3>
              <span
                className={`font-label text-[11px] font-medium ${
                  botFiltered ? 'text-secondary' : 'text-accent-text'
                }`}
              >
                {botFiltered ? '已过滤 Bot 噪声' : '当前包含 Bot 事件'}
              </span>
            </div>

            <EChartBox option={splitBarOption} className="w-full h-8" />

            <div className="grid grid-cols-2 gap-3">
              <div className="p-3.5 rounded-lg bg-surface-container-low/75 border border-outline-variant/50">
                <div className="flex items-center gap-2 text-xs text-on-surface-variant">
                  <span className="w-2.5 h-2.5 rounded-sm bg-primary" />
                  人类开发者
                </div>
                <div className="font-label text-xl sm:text-2xl font-bold text-on-surface mt-1.5">
                  <RollingNumber value={overview.humanPct} decimals={1} suffix="%" />
                </div>
                <div className="font-label text-[11px] text-on-surface-variant mt-0.5">
                  <RollingNumber value={overview.humanEvents} suffix=" 次有效事件" />
                </div>
              </div>

              <div className="p-3.5 rounded-lg bg-surface-container-low/75 border border-outline-variant/50">
                <div className="flex items-center gap-2 text-xs text-on-surface-variant">
                  <span
                    className={`w-2.5 h-2.5 rounded-sm ${
                      botFiltered ? 'bg-outline-variant' : 'bg-on-tertiary-container'
                    }`}
                  />
                  Bot 机器人
                </div>
                <div className="font-label text-xl sm:text-2xl font-bold text-on-surface mt-1.5">
                  <RollingNumber value={overview.botPct} decimals={1} suffix="%" />
                </div>
                <div className="font-label text-[11px] text-on-surface-variant mt-0.5">
                  <RollingNumber value={overview.botEvents} suffix=" 次自动化事件" />
                </div>
              </div>
            </div>
          </div>

          {/* Card B: Interactive ECharts Donut */}
          <div
            className={`telemetry-surface border rounded-xl p-5 flex flex-col gap-4 transition-colors duration-300 ${
              activeBeat === 2 ? 'border-primary' : 'border-outline-variant'
            }`}
          >
            <div className="flex items-center justify-between">
              <h3 className="text-sm font-headline font-semibold text-on-surface">事件分类占比</h3>
              <span className="font-label text-[11px] text-on-surface-variant">
                ECharts · 悬停联动明细
              </span>
            </div>

            <div className="flex flex-col sm:flex-row items-center gap-6">
              <div className="relative w-40 h-40 shrink-0">
                <EChartBox
                  option={donutOption}
                  className="w-full h-full"
                  onChartReady={(c) => {
                    donutChartRef.current = c;
                  }}
                  onMouseOver={(params) => {
                    const data = params.data as { id?: string } | undefined;
                    if (data?.id) setHoveredCat(data.id);
                  }}
                  onMouseOut={() => setHoveredCat(null)}
                />

                <div className="pointer-events-none absolute inset-0 flex flex-col items-center justify-center text-center px-2">
                  <span className="font-label text-base font-bold text-on-surface tabular-nums">
                    {activeCatObj ? `${activeCatObj.pct}%` : overview.totalShort}
                  </span>
                  <span className="font-label text-[10px] text-on-surface-variant">
                    {activeCatObj ? activeCatObj.name : 'EVENTS'}
                  </span>
                </div>
              </div>

              <div className="flex-1 w-full flex flex-col gap-2 text-xs">
                {categories.map((cat, idx) => {
                  const isHovered = hoveredCat === cat.id;
                  return (
                    <div
                      key={cat.id}
                      onMouseEnter={() => handleLegendEnter(cat.id, idx)}
                      onMouseLeave={() => handleLegendLeave(idx)}
                      className={`flex items-center justify-between px-2 py-1 rounded cursor-pointer transition-colors ${
                        isHovered ? 'bg-surface-container-low' : ''
                      }`}
                    >
                      <span className="flex items-center gap-2 text-on-surface font-medium">
                        <span className={`w-2.5 h-2.5 rounded-sm ${cat.dotClass}`} />
                        {cat.name}
                        <span className="font-label text-[11px] text-on-surface-variant font-normal">
                          {cat.sublabel}
                        </span>
                      </span>
                      <span className="font-label font-semibold tabular-nums text-on-surface">
                        <RollingNumber value={cat.pct} suffix="%" />
                      </span>
                    </div>
                  );
                })}
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}
