import { useMemo, useRef, useState } from 'react';
import type { PulseDataset } from '../data/pulseData';
import type { ECharts, EChartsCoreOption } from '../lib/echarts';
import { SWISS_TOOLTIP_BASE } from '../lib/echarts';
import { RollingNumber } from './AnimatedNumber';
import { EChartBox } from './EChartBox';

interface MomentumSectionProps {
  dataset: PulseDataset;
  momentumProgress: number;
}

function formatAxisCompact(val: number): string {
  if (val >= 1_000_000) return `${(val / 1_000_000).toFixed(1)}M`;
  if (val >= 1_000) return `${Math.round(val / 1_000)}K`;
  return String(val);
}

export function MomentumSection({ dataset, momentumProgress }: MomentumSectionProps) {
  const chartRef = useRef<ECharts | null>(null);
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  const activeIdx = hoverIdx !== null ? hoverIdx : dataset.trend.length - 1;
  const activePoint = dataset.trend[activeIdx] || dataset.trend[dataset.trend.length - 1];
  const drawPct = Math.max(0.12, Math.min(1, momentumProgress));

  const option = useMemo<EChartsCoreOption>(() => {
    const times = dataset.trend.map((p) => p.time);
    const heatData = dataset.trend.map((p) => p.heatScore);
    const volData = dataset.trend.map((p) => p.eventVolume);
    const lastIdx = dataset.trend.length - 1;
    const peakTime = times[lastIdx];
    const peakHeat = heatData[lastIdx];

    return {
      animationDuration: 1050,
      animationDurationUpdate: 600,
      animationEasing: 'cubicOut',
      grid: { left: 48, right: 48, top: 24, bottom: 28 },
      tooltip: {
        ...SWISS_TOOLTIP_BASE,
        trigger: 'axis',
        confine: true,
        axisPointer: {
          type: 'line',
          lineStyle: {
            color: 'rgba(24, 24, 27, 0.35)',
            width: 1,
            type: 'dashed',
          },
        },
        formatter: (params: unknown) => {
          const arr = Array.isArray(params) ? params : [params];
          const first = arr[0] as { dataIndex?: number } | undefined;
          const idx = first?.dataIndex ?? lastIdx;
          const pt = dataset.trend[idx];
          if (!pt) return '';
          return `<div style="font-size:11px;line-height:1.65">
            <div style="font-weight:700;color:#000000;margin-bottom:2px">${pt.time} · ${pt.topRepo}</div>
            <div>热度总分：<strong>${pt.heatScore.toLocaleString('en-US')}</strong></div>
            <div>事件总量：<strong style="color:#006e2d">${pt.eventVolume.toLocaleString('en-US')}</strong></div>
          </div>`;
        },
      },
      xAxis: {
        type: 'category',
        boundaryGap: false,
        data: times,
        axisLine: { lineStyle: { color: '#e4e4e7' } },
        axisTick: { show: false },
        axisLabel: {
          color: '#77767b',
          fontFamily: 'JetBrains Mono, monospace',
          fontSize: 11,
          interval: 1,
        },
      },
      yAxis: [
        {
          type: 'value',
          splitNumber: 4,
          axisLine: { show: false },
          axisTick: { show: false },
          splitLine: { lineStyle: { color: '#eeeeef', width: 1 } },
          axisLabel: {
            color: '#77767b',
            fontFamily: 'JetBrains Mono, monospace',
            fontSize: 10,
            formatter: formatAxisCompact,
          },
        },
        {
          type: 'value',
          splitNumber: 4,
          axisLine: { show: false },
          axisTick: { show: false },
          splitLine: { show: false },
          axisLabel: {
            color: '#006e2d',
            fontFamily: 'JetBrains Mono, monospace',
            fontSize: 10,
            formatter: formatAxisCompact,
          },
        },
      ],
      series: [
        {
          name: '热度总分',
          type: 'line',
          yAxisIndex: 0,
          smooth: 0.35,
          showSymbol: false,
          symbol: 'circle',
          symbolSize: 7,
          lineStyle: { color: '#000000', width: 2.5 },
          itemStyle: { color: '#000000', borderColor: '#ffffff', borderWidth: 2 },
          areaStyle: {
            color: {
              type: 'linear',
              x: 0,
              y: 0,
              x2: 0,
              y2: 1,
              colorStops: [
                { offset: 0, color: 'rgba(24, 24, 27, 0.13)' },
                { offset: 1, color: 'rgba(24, 24, 27, 0.0)' },
              ],
            },
          },
          data: heatData,
        },
        {
          name: '事件总量',
          type: 'line',
          yAxisIndex: 1,
          smooth: 0.35,
          showSymbol: false,
          symbol: 'circle',
          symbolSize: 6,
          lineStyle: { color: '#006e2d', width: 2, type: [5, 3] },
          itemStyle: { color: '#006e2d', borderColor: '#ffffff', borderWidth: 2 },
          data: volData,
        },
        {
          name: '最新峰值',
          type: 'effectScatter',
          yAxisIndex: 0,
          coordinateSystem: 'cartesian2d',
          rippleEffect: {
            brushType: 'stroke',
            scale: 3.2,
            period: 3.5,
          },
          symbolSize: 9,
          itemStyle: { color: '#e45405' },
          silent: true,
          data: [[peakTime, peakHeat]],
        },
      ],
    };
  }, [dataset.trend]);

  const focusMilestone = (idx: number) => {
    setHoverIdx(idx);
    const chart = chartRef.current;
    if (chart && !chart.isDisposed()) {
      chart.dispatchAction({ type: 'showTip', seriesIndex: 0, dataIndex: idx });
    }
  };

  return (
    <section id="chapter-04" className="story-chapter max-w-5xl mx-auto px-4 sm:px-6 py-20">
      <div className="flex flex-col md:flex-row md:items-end justify-between gap-4 mb-6">
        <div>
          <div className="font-label text-xs text-accent-text font-semibold tracking-wide mb-2">
            04 / 时间轴上的爆发
          </div>
          <h2 className="font-headline text-2xl sm:text-3xl font-bold tracking-tight text-on-surface">
            {dataset.meta.trendTitle}
          </h2>
        </div>

        <div className="flex items-center gap-5 text-xs">
          <span className="flex items-center gap-2 text-on-surface font-medium">
            <span className="w-4 h-0.5 bg-primary" />
            热度总分 (heat_weight)
          </span>
          <span className="flex items-center gap-2 text-on-surface-variant">
            <span className="w-4 h-0.5 bg-secondary" />
            事件总量
          </span>
        </div>
      </div>

      {/* Live Crosshair Readout Bar */}
      <div className="mb-4 telemetry-surface border border-outline-variant/80 rounded-xl px-4 py-3 flex flex-wrap items-center justify-between gap-3 text-xs">
        <div className="flex items-center gap-3">
          <span className="font-label px-2 py-0.5 rounded bg-primary text-on-primary font-semibold tabular-nums">
            {activePoint.time}
          </span>
          <span className="text-on-surface-variant">
            领涨项目：
            <strong className="font-label text-on-surface ml-1">{activePoint.topRepo}</strong>
          </span>
        </div>

        <div className="flex items-center gap-5 font-label tabular-nums">
          <span>
            热度：
            <strong className="text-on-surface">
              <RollingNumber value={activePoint.heatScore} durationMs={260} />
            </strong>
          </span>
          <span>
            事件：
            <strong className="text-secondary">
              <RollingNumber value={activePoint.eventVolume} durationMs={260} />
            </strong>
          </span>
        </div>
      </div>

      <div className="telemetry-surface border border-outline-variant rounded-xl p-4 sm:p-7">
        <EChartBox
          option={option}
          className="w-full h-72"
          onChartReady={(c) => {
            chartRef.current = c;
          }}
          onUpdateAxisPointer={(event) => {
            const axesInfo = event.axesInfo as Array<{ value?: number }> | undefined;
            const idx = axesInfo?.[0]?.value;
            if (typeof idx === 'number' && idx >= 0 && idx < dataset.trend.length) {
              setHoverIdx(idx);
            }
          }}
        />

        {/* 4 Narrative Milestone Callouts */}
        <div className="mt-5 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
          {[0, 4, 8, 12].map((idx, mOrder) => {
            const pt = dataset.trend[idx];
            if (!pt?.milestoneTitle) return null;
            const threshold = mOrder * 0.24;
            const revealed = drawPct >= threshold;
            const isSelected = activeIdx === idx;
            return (
              <button
                key={pt.time}
                type="button"
                onMouseEnter={() => focusMilestone(idx)}
                onClick={() => focusMilestone(idx)}
                className={`text-left p-3.5 rounded-lg border transition-all duration-300 ${
                  isSelected
                    ? 'bg-surface-container-low border-primary'
                    : 'bg-surface-container-low/50 border-outline-variant/60 hover:border-outline'
                } ${revealed ? 'opacity-100 translate-y-0' : 'opacity-40 translate-y-1'}`}
              >
                <div className="font-label text-[11px] font-semibold text-on-surface">
                  {pt.milestoneTitle}
                </div>
                <p className="mt-1 text-xs text-on-surface-variant leading-relaxed">
                  {pt.milestoneNote}
                </p>
              </button>
            );
          })}
        </div>
      </div>
    </section>
  );
}
