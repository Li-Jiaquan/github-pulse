import { useMemo, useState } from 'react';
import type { PulseDataset } from '../data/pulseData';
import type { EChartsCoreOption } from '../lib/echarts';
import { SWISS_TOOLTIP_BASE } from '../lib/echarts';
import { RollingNumber } from './AnimatedNumber';
import { EChartBox } from './EChartBox';

interface EcosystemSectionProps {
  dataset: PulseDataset;
}

const DAY_LABELS = ['D-6', 'D-5', 'D-4', 'D-3', 'D-2', 'D-1', '今日'];

function RisingSparkline({ values, hot }: { values: number[]; hot: boolean }) {
  const option = useMemo<EChartsCoreOption>(() => {
    const color = hot ? '#e45405' : '#006e2d';
    return {
      animationDuration: 650,
      grid: { left: 2, right: 2, top: 4, bottom: 2 },
      tooltip: {
        ...SWISS_TOOLTIP_BASE,
        trigger: 'axis',
        confine: true,
        formatter: (params: unknown) => {
          const arr = Array.isArray(params) ? params : [params];
          const first = arr[0] as { name?: string; value?: number } | undefined;
          if (!first) return '';
          return `<div style="font-size:11px"><strong>${first.name}</strong> · +${first.value}/天</div>`;
        },
      },
      xAxis: {
        type: 'category',
        show: false,
        boundaryGap: false,
        data: DAY_LABELS.slice(0, values.length),
      },
      yAxis: {
        type: 'value',
        show: false,
        min: (v: { min: number }) => Math.max(0, v.min - 20),
      },
      series: [
        {
          type: 'line',
          data: values,
          smooth: 0.35,
          showSymbol: false,
          lineStyle: { color, width: 1.8 },
          itemStyle: { color },
          areaStyle: {
            color: {
              type: 'linear',
              x: 0,
              y: 0,
              x2: 0,
              y2: 1,
              colorStops: [
                { offset: 0, color: hot ? 'rgba(228, 84, 5, 0.16)' : 'rgba(0, 110, 45, 0.15)' },
                { offset: 1, color: 'rgba(255, 255, 255, 0)' },
              ],
            },
          },
        },
      ],
    };
  }, [values, hot]);

  return <EChartBox option={option} className="w-[84px] h-[28px] shrink-0" />;
}

export function EcosystemSection({ dataset }: EcosystemSectionProps) {
  const [metricMode, setMetricMode] = useState<'stars' | 'repos'>('stars');
  const [selectedLang, setSelectedLang] = useState<string | null>(null);

  const sortedLanguages = useMemo(
    () =>
      [...dataset.languages].sort((a, b) =>
        metricMode === 'stars' ? b.stars - a.stars : b.repos - a.repos
      ),
    [dataset.languages, metricMode]
  );

  // ECharts Horizontal Bar Chart for Language Distribution
  const langChartOption = useMemo<EChartsCoreOption>(() => {
    const isStars = metricMode === 'stars';
    return {
      animationDuration: 700,
      animationDurationUpdate: 550,
      animationEasing: 'cubicOut',
      grid: { left: 78, right: 86, top: 8, bottom: 8 },
      tooltip: {
        ...SWISS_TOOLTIP_BASE,
        trigger: 'axis',
        axisPointer: { type: 'none' },
        confine: true,
        formatter: (params: unknown) => {
          const arr = Array.isArray(params) ? params : [params];
          const first = arr[0] as { data?: { language?: string; stars?: number; repos?: number } } | undefined;
          const d = first?.data;
          if (!d) return '';
          return `<div style="font-size:11px;line-height:1.6"><strong>${d.language}</strong><br/>Star 增量：<strong>${d.stars?.toLocaleString('en-US')} ★</strong><br/>活跃仓库：<strong>${d.repos?.toLocaleString('en-US')}</strong><br/><span style="color:#77767b">点击柱条可联动筛选右侧新星</span></div>`;
        },
      },
      xAxis: {
        type: 'value',
        show: false,
        max: (v: { max: number }) => Math.round(v.max * 1.1),
      },
      yAxis: {
        type: 'category',
        inverse: true,
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: {
          color: '#1a1c1d',
          fontFamily: 'Inter, PingFang SC, sans-serif',
          fontWeight: 600,
          fontSize: 12,
        },
        data: sortedLanguages.map((l) => l.language),
      },
      series: [
        {
          type: 'bar',
          barWidth: 12,
          universalTransition: true,
          showBackground: true,
          backgroundStyle: {
            color: '#eeeeef',
            borderRadius: 6,
          },
          label: {
            show: true,
            position: 'right',
            distance: 8,
            color: '#47464b',
            fontFamily: 'JetBrains Mono, monospace',
            fontSize: 11,
            formatter: (params: unknown) => {
              const p = params as { value?: number };
              const val = Number(p.value ?? 0).toLocaleString('en-US');
              return isStars ? `${val} ★` : `${val} 仓`;
            },
          },
          data: sortedLanguages.map((l) => {
            const isSelected = selectedLang === l.language;
            const dimmed = selectedLang !== null && !isSelected;
            const baseColor = l.accent ? '#e45405' : '#18181b';
            return {
              value: isStars ? l.stars : l.repos,
              language: l.language,
              stars: l.stars,
              repos: l.repos,
              itemStyle: {
                color: baseColor,
                opacity: dimmed ? 0.28 : 1,
                borderRadius: [0, 6, 6, 0],
              },
            };
          }),
        },
      ],
    };
  }, [sortedLanguages, metricMode, selectedLang]);

  return (
    <section
      id="chapter-03"
      className="story-chapter max-w-5xl mx-auto px-4 sm:px-6 py-20 border-b border-outline-variant/60"
    >
      <div className="flex flex-col sm:flex-row sm:items-end justify-between gap-4 mb-8">
        <div>
          <div className="font-label text-xs text-secondary font-semibold tracking-wide mb-2">
            03 / 技术风向与黑马
          </div>
          <h2 className="font-headline text-2xl sm:text-3xl font-bold tracking-tight text-on-surface">
            下一波开源浪潮正在哪里聚集？
          </h2>
        </div>

        {selectedLang && (
          <button
            type="button"
            onClick={() => setSelectedLang(null)}
            className="self-start sm:self-auto inline-flex items-center gap-1.5 px-3 py-1 rounded-full bg-primary text-on-primary font-label text-xs hover:opacity-90 transition-opacity"
          >
            <span>联动筛选：{selectedLang}</span>
            <span className="material-symbols-outlined text-[14px]">close</span>
          </button>
        )}
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {/* Left Card: ECharts Language Distribution Bar Chart */}
        <div className="telemetry-surface border border-outline-variant rounded-xl p-6 flex flex-col gap-4">
          <div className="flex items-center justify-between gap-2">
            <div>
              <h3 className="text-base font-headline font-semibold text-on-surface">
                热门编程语言分布
              </h3>
              <p className="font-label text-[10px] text-on-surface-variant mt-0.5">
                ECharts · 点击柱条联动筛选新星与标签
              </p>
            </div>
            <div className="inline-flex items-center bg-surface-container-low p-0.5 rounded-lg border border-outline-variant/60 font-label text-[11px] shrink-0">
              <button
                type="button"
                onClick={() => setMetricMode('stars')}
                className={`px-2 py-0.5 rounded transition-colors ${
                  metricMode === 'stars'
                    ? 'bg-surface-container-lowest text-primary font-semibold'
                    : 'text-on-surface-variant hover:text-on-surface'
                }`}
              >
                Star 增量
              </button>
              <button
                type="button"
                onClick={() => setMetricMode('repos')}
                className={`px-2 py-0.5 rounded transition-colors ${
                  metricMode === 'repos'
                    ? 'bg-surface-container-lowest text-primary font-semibold'
                    : 'text-on-surface-variant hover:text-on-surface'
                }`}
              >
                活跃仓库
              </button>
            </div>
          </div>

          <EChartBox
            option={langChartOption}
            className="w-full h-[256px] cursor-pointer"
            onClick={(params) => {
              const name = params.name as string | undefined;
              if (name) {
                setSelectedLang((prev) => (prev === name ? null : name));
              }
            }}
          />
        </div>

        {/* Right Card: Rising Stars with ECharts velocity sparklines */}
        <div className="telemetry-surface border border-outline-variant rounded-xl p-6 flex flex-col gap-5">
          <div className="flex items-center justify-between">
            <h3 className="text-base font-headline font-semibold text-on-surface">
              黑马新星榜 (日均涨星)
            </h3>
            <span className="font-label text-[11px] text-accent-text font-medium">
              stars_per_day
            </span>
          </div>

          <div className="divide-y divide-outline-variant/50 text-xs">
            {dataset.risingRepos.map((repo) => {
              const matched = selectedLang === null || repo.language === selectedLang;
              return (
                <div
                  key={repo.id}
                  className={`py-3 first:pt-0 last:pb-0 flex items-center justify-between gap-3 transition-opacity duration-200 ${
                    matched ? 'opacity-100' : 'opacity-30'
                  }`}
                >
                  <div className="min-w-0 flex-1">
                    <a
                      className="group inline-flex items-center gap-1 font-semibold text-on-surface hover:text-accent-text hover:underline underline-offset-4 transition-colors truncate"
                      href={repo.url}
                      rel="noopener noreferrer"
                      target="_blank"
                    >
                      <span className="truncate">{repo.name}</span>
                      <span className="material-symbols-outlined text-[13px] text-on-surface-variant group-hover:text-accent-text shrink-0 transition-colors">
                        open_in_new
                      </span>
                    </a>
                    <div className="font-label text-[11px] text-on-surface-variant mt-0.5">
                      {repo.language} · Fork/Star {repo.forkStarRatio.toFixed(2)}
                    </div>
                  </div>

                  <RisingSparkline values={repo.sparkline} hot={repo.hot} />

                  <span
                    className={`font-label text-xs font-semibold px-2.5 py-1 rounded-md shrink-0 tabular-nums ${
                      repo.hot
                        ? 'text-accent-text bg-tertiary-fixed/60'
                        : 'text-secondary bg-secondary-container/40'
                    }`}
                  >
                    <RollingNumber value={repo.starsPerDay} prefix="+" suffix="/天" />
                  </span>
                </div>
              );
            })}
          </div>
        </div>
      </div>

      {/* Topic Tags Strip with language cross-highlighting */}
      <div className="mt-6 telemetry-surface border border-outline-variant rounded-xl p-6 flex flex-col sm:flex-row sm:items-center justify-between gap-4">
        <div className="shrink-0">
          <h3 className="text-sm font-headline font-semibold text-on-surface">热门开源 Topic 标签</h3>
          <p className="font-label text-[11px] text-on-surface-variant mt-0.5">
            TOP 8 TRENDING TOPICS · 点击柱图语言联动高亮
          </p>
        </div>

        <div className="flex flex-wrap gap-2">
          {dataset.topics.map((topic) => {
            const matched = selectedLang === null || topic.languages.includes(selectedLang);
            const countClass =
              topic.tone === 'accent'
                ? 'text-accent-text'
                : topic.tone === 'secondary'
                  ? 'text-secondary'
                  : 'text-on-surface-variant';
            return (
              <span
                key={topic.tag}
                className={`px-3 py-1.5 rounded-lg border font-label text-xs tabular-nums transition-all duration-200 ${
                  matched
                    ? 'bg-surface-container-low border-outline-variant/80 text-on-surface opacity-100'
                    : 'bg-surface-container-low/40 border-outline-variant/40 text-on-surface-variant opacity-35'
                }`}
              >
                {topic.tag}{' '}
                <strong className={`${countClass} ml-1`}>
                  <RollingNumber value={topic.count} />
                </strong>
              </span>
            );
          })}
        </div>
      </div>
    </section>
  );
}
