import { Fragment, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { PulseDataset, RepoRankItem } from '../data/pulseData';
import type { EChartsCoreOption } from '../lib/echarts';
import { SWISS_TOOLTIP_BASE } from '../lib/echarts';
import { RollingNumber } from './AnimatedNumber';
import { EChartBox } from './EChartBox';

interface LeaderboardSectionProps {
  dataset: PulseDataset;
  liveDelta: number;
}

const SPARK_HOURS = ['00:00', '02:00', '04:00', '06:00', '08:00', '10:00', '12:00', '14:00', '16:00', '18:00', '20:00', '22:00'];

function MiniSparkline({ data, accent }: { data: number[]; accent: boolean }) {
  const option = useMemo<EChartsCoreOption>(() => {
    const color = accent ? '#e45405' : '#000000';
    return {
      animationDuration: 600,
      animationEasing: 'cubicOut',
      grid: { left: 4, right: 6, top: 6, bottom: 4 },
      tooltip: {
        ...SWISS_TOOLTIP_BASE,
        trigger: 'axis',
        confine: true,
        formatter: (params: unknown) => {
          const arr = Array.isArray(params) ? params : [params];
          const first = arr[0] as { name?: string; value?: number } | undefined;
          if (!first) return '';
          return `<div style="font-size:11px;line-height:1.4"><strong>${first.name}</strong> · 动能指数 <span style="color:${color};font-weight:700">${first.value}</span></div>`;
        },
      },
      xAxis: {
        type: 'category',
        show: false,
        boundaryGap: false,
        data: SPARK_HOURS.slice(0, data.length),
      },
      yAxis: {
        type: 'value',
        show: false,
        min: (v: { min: number }) => Math.max(0, v.min - 8),
      },
      series: [
        {
          type: 'line',
          data,
          smooth: 0.35,
          showSymbol: false,
          symbolSize: 5,
          lineStyle: { color, width: 2 },
          itemStyle: { color },
          areaStyle: {
            color: {
              type: 'linear',
              x: 0,
              y: 0,
              x2: 0,
              y2: 1,
              colorStops: [
                { offset: 0, color: accent ? 'rgba(228, 84, 5, 0.18)' : 'rgba(24, 24, 27, 0.14)' },
                { offset: 1, color: 'rgba(255, 255, 255, 0)' },
              ],
            },
          },
        },
      ],
    };
  }, [data, accent]);

  return <EChartBox option={option} className="w-48 h-12" />;
}

export function LeaderboardSection({ dataset, liveDelta }: LeaderboardSectionProps) {
  const sectionRef = useRef<HTMLElement>(null);
  const [entered, setEntered] = useState(false);
  const [expandedId, setExpandedId] = useState<string | null>(null);

  // FLIP animation tracking for smooth row reordering
  const rowRefs = useRef<Map<string, HTMLTableRowElement>>(new Map());
  const prevTopsRef = useRef<Map<string, number>>(new Map());

  useEffect(() => {
    const el = sectionRef.current;
    if (!el) return;
    const obs = new IntersectionObserver(
      (entries) => {
        if (entries.some((e) => e.isIntersecting)) {
          setEntered(true);
          obs.disconnect();
        }
      },
      { threshold: 0.08 }
    );
    obs.observe(el);
    return () => obs.disconnect();
  }, []);

  useLayoutEffect(() => {
    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    const nextTops = new Map<string, number>();
    rowRefs.current.forEach((node, id) => {
      nextTops.set(id, node.getBoundingClientRect().top);
    });

    if (!reduced && prevTopsRef.current.size > 0) {
      rowRefs.current.forEach((node, id) => {
        const prevTop = prevTopsRef.current.get(id);
        const nextTop = nextTops.get(id);
        if (prevTop !== undefined && nextTop !== undefined) {
          const dy = prevTop - nextTop;
          if (Math.abs(dy) > 1) {
            node.style.transition = 'none';
            node.style.transform = `translateY(${dy}px)`;
            requestAnimationFrame(() => {
              node.style.transition = 'transform 520ms cubic-bezier(0.16, 1, 0.3, 1)';
              node.style.transform = 'translateY(0)';
            });
          }
        }
      });
    }

    prevTopsRef.current = nextTops;
  }, [dataset.ranking]);

  const setRowRef = (id: string) => (el: HTMLTableRowElement | null) => {
    if (el) rowRefs.current.set(id, el);
    else rowRefs.current.delete(id);
  };

  return (
    <section
      ref={sectionRef}
      id="chapter-01"
      className="story-chapter max-w-5xl mx-auto px-4 sm:px-6 py-16 border-b border-outline-variant/60"
    >
      <div className="flex flex-col sm:flex-row sm:items-end justify-between gap-4 mb-6">
        <div>
          <div className="font-label text-xs text-accent-text font-semibold tracking-wide mb-2">
            01 / 今日巅峰 · 核心榜单
          </div>
          <h2 className="font-headline text-2xl sm:text-3xl font-bold tracking-tight text-on-surface">
            {dataset.meta.leaderboardTitle}
          </h2>
          <p className="mt-1.5 text-sm text-on-surface-variant">
            {dataset.meta.leaderboardSubtitle} · 点击任意行展开实时明细
          </p>
        </div>
        <span className="self-start sm:self-auto px-3 py-1 rounded-full bg-surface-container-low border border-outline-variant/70 text-xs font-medium text-on-surface">
          {dataset.botFiltered ? '仅统计人类开发者' : '全量事件（含 Bot）'}
        </span>
      </div>

      <div className="telemetry-surface border border-outline-variant rounded-xl overflow-hidden">
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="bg-surface-container-low/80 border-b border-outline-variant text-[11px] font-label text-on-surface-variant uppercase">
                <th className="py-3.5 pl-6 pr-3 font-medium w-20">排名</th>
                <th className="py-3.5 px-3 font-medium">仓库名称</th>
                <th className="py-3.5 px-3 font-medium w-52">热度总分</th>
                <th className="py-3.5 px-3 font-medium text-right">Star 增量</th>
                <th className="py-3.5 px-3 font-medium text-right">Fork 增量</th>
                <th className="py-3.5 pl-3 pr-6 font-medium text-right">PR / Push</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-outline-variant/50 text-sm">
              {dataset.ranking.map((repo: RepoRankItem, idx: number) => {
                const isTop3 = repo.rank <= 3;
                const isExpanded = expandedId === repo.id;
                const rankDiff = repo.prevRank - repo.rank;
                const liveHeat = repo.heatScore + (idx === 0 ? liveDelta * 3 : idx < 3 ? liveDelta : 0);
                const totalEvents = repo.starDelta + repo.forkDelta + repo.prPush;
                const starShare = Math.round((repo.starDelta / Math.max(1, totalEvents)) * 100);
                const forkShare = Math.round((repo.forkDelta / Math.max(1, totalEvents)) * 100);
                const prShare = Math.max(5, 100 - starShare - forkShare);

                return (
                  <Fragment key={repo.id}>
                    <tr
                      ref={setRowRef(repo.id)}
                      onClick={() => setExpandedId(isExpanded ? null : repo.id)}
                      className={`cursor-pointer transition-colors duration-150 ${
                        isExpanded
                          ? 'bg-surface-container-low/90'
                          : 'hover:bg-surface-container-low/60'
                      }`}
                    >
                      <td className="py-3.5 pl-6 pr-3 font-label tabular-nums">
                        <div className="flex items-center gap-1.5">
                          <span
                            className={
                              isTop3
                                ? 'font-bold text-accent-text'
                                : 'font-semibold text-on-surface-variant'
                            }
                          >
                            #{String(repo.rank).padStart(2, '0')}
                          </span>
                          {rankDiff !== 0 && (
                            <span
                              className={`text-[10px] font-semibold ${
                                rankDiff > 0 ? 'text-secondary' : 'text-accent-text'
                              }`}
                            >
                              {rankDiff > 0 ? `▲${rankDiff}` : `▼${Math.abs(rankDiff)}`}
                            </span>
                          )}
                        </div>
                      </td>

                      <td className="py-3.5 px-3">
                        <div className="flex items-center gap-2.5">
                          <a
                            onClick={(e) => e.stopPropagation()}
                            className="group inline-flex items-center gap-1.5 font-semibold text-on-surface hover:text-accent-text hover:underline underline-offset-4 transition-colors"
                            href={repo.url}
                            rel="noopener noreferrer"
                            target="_blank"
                          >
                            <span>{repo.name}</span>
                            <span className="material-symbols-outlined text-[14px] text-on-surface-variant group-hover:text-accent-text transition-colors">
                              open_in_new
                            </span>
                          </a>
                          <span className="px-2 py-0.5 rounded bg-surface-container text-[11px] font-label text-on-surface-variant">
                            {repo.language}
                          </span>
                        </div>
                      </td>

                      <td className="py-3.5 px-3">
                        <div className="flex items-center gap-3">
                          <RollingNumber
                            value={liveHeat}
                            className={`font-label w-20 ${
                              isTop3 ? 'font-semibold text-on-surface' : 'text-on-surface'
                            }`}
                          />
                          <div className="flex-1 h-1.5 bg-surface-container rounded-full overflow-hidden">
                            <div
                              className={`h-full origin-left rounded-full transition-transform duration-700 ${
                                isTop3 ? 'bg-on-tertiary-container' : 'bg-primary'
                              }`}
                              style={{
                                transitionTimingFunction: 'cubic-bezier(0.16, 1, 0.3, 1)',
                                transitionDelay: `${Math.min(idx * 35, 280)}ms`,
                                transform: `scaleX(${entered ? repo.barPct / 100 : 0})`,
                              }}
                            />
                          </div>
                        </div>
                      </td>

                      <td className="py-3.5 px-3 text-right font-label font-semibold text-secondary tabular-nums">
                        <RollingNumber value={repo.starDelta} prefix="+" />
                      </td>
                      <td className="py-3.5 px-3 text-right font-label text-on-surface tabular-nums">
                        <RollingNumber value={repo.forkDelta} prefix="+" />
                      </td>
                      <td className="py-3.5 pl-3 pr-6 text-right font-label text-on-surface-variant tabular-nums">
                        <div className="inline-flex items-center gap-2">
                          <RollingNumber value={repo.prPush} />
                          <span
                            className={`material-symbols-outlined text-[15px] transition-transform duration-200 ${
                              isExpanded ? 'rotate-180 text-primary' : 'text-outline'
                            }`}
                          >
                            expand_more
                          </span>
                        </div>
                      </td>
                    </tr>

                    {isExpanded && (
                      <tr className="bg-surface-container-low/50">
                        <td colSpan={6} className="px-6 py-4">
                          <div className="flex flex-col md:flex-row md:items-center justify-between gap-4">
                            <div className="flex-1 min-w-0">
                              <div className="text-xs font-medium text-on-surface">
                                {repo.summary}
                              </div>
                              <div className="mt-2.5 flex flex-col gap-1.5">
                                <div className="flex items-center justify-between font-label text-[11px] text-on-surface-variant">
                                  <span>事件结构拆解</span>
                                  <span className="tabular-nums">
                                    Star {starShare}% · Fork {forkShare}% · PR/Push {prShare}%
                                  </span>
                                </div>
                                <div className="w-full h-1.5 rounded-full bg-surface-container overflow-hidden flex">
                                  <div
                                    className="h-full bg-secondary"
                                    style={{ width: `${starShare}%` }}
                                  />
                                  <div
                                    className="h-full bg-primary"
                                    style={{ width: `${forkShare}%` }}
                                  />
                                  <div
                                    className="h-full bg-on-tertiary-container"
                                    style={{ width: `${prShare}%` }}
                                  />
                                </div>
                              </div>
                            </div>

                            <div className="flex items-center gap-4 shrink-0 border-t md:border-t-0 md:border-l border-outline-variant/60 pt-3 md:pt-0 md:pl-5">
                              <div>
                                <div className="font-label text-[10px] text-on-surface-variant">
                                  24H 动能曲线
                                </div>
                                <MiniSparkline data={repo.sparkline} accent={isTop3} />
                              </div>
                              <a
                                href={repo.url}
                                target="_blank"
                                rel="noopener noreferrer"
                                className="px-3 py-1.5 rounded-lg bg-primary text-on-primary text-xs font-medium hover:opacity-90 transition-opacity"
                              >
                                访问仓库
                              </a>
                            </div>
                          </div>
                        </td>
                      </tr>
                    )}
                  </Fragment>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>
    </section>
  );
}
