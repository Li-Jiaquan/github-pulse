import type { PulseDataset } from '../data/pulseData';
import { OdometerNumber, RollingNumber } from './AnimatedNumber';

interface HeroSectionProps {
  dataset: PulseDataset;
  liveDelta: number;
  heroProgress: number;
}

export function HeroSection({ dataset, liveDelta, heroProgress }: HeroSectionProps) {
  const { meta, overview, botFiltered } = dataset;
  const totalEventsLive = overview.totalEvents + liveDelta;
  const heatScoreLive = overview.totalHeatScore + Math.round(liveDelta * 2.2);
  const starForkLive = overview.starForkTotal + Math.round(liveDelta * 0.25);

  return (
    <section
      id="chapter-00"
      className="story-chapter relative max-w-5xl mx-auto px-4 sm:px-6 pt-12 pb-16 border-b border-outline-variant/60"
      style={{
        transform: `translateY(${Math.round(heroProgress * -10)}px)`,
      }}
    >
      {/* Architectural corner registration marks */}
      <span
        aria-hidden="true"
        className="hidden sm:block absolute top-6 left-6 font-label text-xs text-outline/60 select-none"
      >
        +
      </span>
      <span
        aria-hidden="true"
        className="hidden sm:block absolute top-6 right-6 font-label text-xs text-outline/60 select-none"
      >
        +
      </span>

      <div className="flex flex-wrap items-center gap-2.5 font-label text-xs text-on-surface-variant mb-4">
        <span className="px-2 py-0.5 rounded bg-surface-container-low border border-outline-variant/60 text-on-surface font-semibold">
          CHAPTER 00
        </span>
        <span>{meta.dateTag}</span>
      </div>

      <h1 className="font-headline text-3xl sm:text-5xl font-bold tracking-tight text-on-surface leading-[1.3] max-w-3xl">
        {meta.heroPrefix}{' '}
        <OdometerNumber
          value={totalEventsLive}
          variant="hero"
          className="text-on-tertiary-container font-label font-extrabold align-[-0.1em] mx-0.5"
        />{' '}
        次脉搏
      </h1>

      <p className="mt-4 text-sm sm:text-base text-on-surface-variant max-w-2xl leading-relaxed">
        从 Kafka 事件流到 Flink 实时状态去重，我们
        {botFiltered ? '剔除了 13.6% 的自动化脚本噪声' : '当前已开启全量模式（含 13.6% Bot 流量）'}
        ，第一时间呈现最受关注的开源项目与代码动能。
      </p>

      {/* Clean 4-Metric Editorial Strip with Split-Flap Numbers */}
      <div className="mt-8 grid grid-cols-2 lg:grid-cols-4 telemetry-surface border border-outline-variant rounded-xl divide-y lg:divide-y-0 lg:divide-x divide-outline-variant/70">
        <div className="p-4 sm:p-5 flex flex-col gap-2 min-w-0">
          <span className="text-xs font-medium text-on-surface-variant">实时事件总量</span>
          <OdometerNumber
            value={totalEventsLive}
            variant="kpi"
            className="font-label text-sm sm:text-lg lg:text-[19px] font-bold tracking-tight text-on-surface"
          />
          <span className="font-label text-[11px] text-secondary font-medium">
            {dataset.period === 'daily' ? 'STREAMING · 5m 刷新' : `${meta.periodLabel} · 离线聚合`}
          </span>
        </div>

        <div className="p-4 sm:p-5 flex flex-col gap-2 min-w-0">
          <span className="text-xs font-medium text-on-surface-variant">全站热度总分</span>
          <OdometerNumber
            value={heatScoreLive}
            variant="kpi"
            className="font-label text-sm sm:text-lg lg:text-[19px] font-bold tracking-tight text-on-surface"
          />
          <span className="font-label text-[11px] text-secondary font-medium tabular-nums">
            +<RollingNumber value={overview.heatDeltaPct} decimals={1} suffix="%" /> 较上期同期
          </span>
        </div>

        <div className="p-4 sm:p-5 flex flex-col gap-2 min-w-0">
          <span className="text-xs font-medium text-on-surface-variant">活跃仓库数</span>
          <OdometerNumber
            value={overview.activeRepos}
            variant="kpi"
            className="font-label text-sm sm:text-lg lg:text-[19px] font-bold tracking-tight text-on-surface"
          />
          <span className="font-label text-[11px] text-on-surface-variant tabular-nums">
            去重活跃仓库 (+<RollingNumber value={overview.activeRepoDeltaPct} decimals={1} suffix="%" />)
          </span>
        </div>

        <div className="p-4 sm:p-5 flex flex-col gap-2 min-w-0">
          <span className="text-xs font-medium text-on-surface-variant">Star / Fork 互动</span>
          <OdometerNumber
            value={starForkLive}
            variant="kpi"
            className="font-label text-sm sm:text-lg lg:text-[19px] font-bold tracking-tight text-on-surface"
          />
          <span className="font-label text-[11px] text-accent-text font-medium tabular-nums">
            Star {overview.starShort} · Fork {overview.forkShort}
          </span>
        </div>
      </div>

      {/* Live Ingestion Conduit Ribbon */}
      <div className="mt-5 telemetry-surface border border-outline-variant/80 rounded-xl px-4 sm:px-5 py-3.5 flex flex-col md:flex-row md:items-center justify-between gap-4">
        <div className="flex items-center gap-2.5 text-xs font-label text-on-surface shrink-0">
          <span className="w-2 h-2 rounded-full bg-secondary" />
          <span className="font-semibold">实时流式链路</span>
          <span className="text-on-surface-variant hidden sm:inline">· {meta.partitionTag}</span>
        </div>

        <div className="flex-1 flex items-center gap-2 min-w-0">
          <span className="font-label text-[11px] px-2 py-0.5 rounded bg-surface-container-low border border-outline-variant/60 text-on-surface shrink-0">
            Kafka 4.3
          </span>
          <div className="relative flex-1 h-px bg-outline-variant overflow-hidden">
            <span
              className="conduit-packet absolute -top-[2px] left-0 w-3 h-[5px] rounded-full bg-primary"
              style={{ animationDelay: '0s' }}
            />
            <span
              className="conduit-packet absolute -top-[2px] left-0 w-2 h-[5px] rounded-full bg-secondary"
              style={{ animationDelay: '1.1s' }}
            />
          </div>
          <span className="font-label text-[11px] px-2 py-0.5 rounded bg-surface-container-low border border-outline-variant/60 text-secondary font-semibold shrink-0">
            Flink 去重 {meta.dedupHitRate}%
          </span>
          <div className="relative flex-1 h-px bg-outline-variant overflow-hidden">
            <span
              className="conduit-packet absolute -top-[2px] left-0 w-3 h-[5px] rounded-full bg-on-tertiary-container"
              style={{ animationDelay: '0.5s' }}
            />
            <span
              className="conduit-packet absolute -top-[2px] left-0 w-2 h-[5px] rounded-full bg-primary"
              style={{ animationDelay: '1.8s' }}
            />
          </div>
          <span className="font-label text-[11px] px-2 py-0.5 rounded bg-surface-container-low border border-outline-variant/60 text-on-surface shrink-0">
            MySQL / HDFS
          </span>
        </div>

        <a
          href="#chapter-01"
          className="inline-flex items-center gap-1 font-label text-xs text-on-surface-variant hover:text-primary transition-colors shrink-0 self-end md:self-auto"
        >
          <span>下滑探索榜单</span>
          <span className="material-symbols-outlined text-[15px]">south</span>
        </a>
      </div>
    </section>
  );
}
