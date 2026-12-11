import { useEffect, useMemo, useState } from 'react';
import { buildPulseDataset, type PeriodKey } from './data/pulseData';
import { useScrollNarrative } from './hooks/useScrollNarrative';
import { AmbientThreeCanvas } from './components/AmbientThreeCanvas';
import { HeaderNav } from './components/HeaderNav';
import { ChapterRail } from './components/ChapterRail';
import { HeroSection } from './components/HeroSection';
import { LeaderboardSection } from './components/LeaderboardSection';
import { SignalNoiseSection } from './components/SignalNoiseSection';
import { EcosystemSection } from './components/EcosystemSection';
import { MomentumSection } from './components/MomentumSection';

export default function App() {
  const [period, setPeriod] = useState<PeriodKey>('daily');
  const [botFiltered, setBotFiltered] = useState(true);
  const [liveDelta, setLiveDelta] = useState(0);
  const [latencyMs, setLatencyMs] = useState(184);

  const { state: scrollState, liveRef: scrollLiveRef } = useScrollNarrative();

  const dataset = useMemo(() => buildPulseDataset(period, botFiltered), [period, botFiltered]);

  // Reset live streaming delta when switching periods
  useEffect(() => {
    setLiveDelta(0);
  }, [period]);

  // Restrained live streaming heartbeat in daily mode
  useEffect(() => {
    if (period !== 'daily' || scrollState.reducedMotion) return;

    const timer = window.setInterval(() => {
      if (document.hidden) return;
      const bump = Math.floor(Math.random() * 17) + 6;
      setLiveDelta((d) => d + bump);
      setLatencyMs(166 + Math.floor(Math.random() * 28));
    }, 3200);

    return () => window.clearInterval(timer);
  }, [period, scrollState.reducedMotion]);

  return (
    <div className="relative min-h-screen flex flex-col">
      {/* Layer 0: Fixed Three.js Light-Mode Architectural Telemetry Background */}
      <AmbientThreeCanvas scrollRef={scrollLiveRef} botFiltered={botFiltered} />

      {/* Foreground Content Layer */}
      <div className="relative z-10 flex flex-col min-h-screen">
        <HeaderNav
          period={period}
          onPeriodChange={setPeriod}
          botFiltered={botFiltered}
          onBotToggle={() => setBotFiltered((v) => !v)}
          latencyMs={latencyMs}
          scrollProgress={scrollState.globalProgress}
        />

        <ChapterRail
          activeChapter={scrollState.activeChapter}
          globalProgress={scrollState.globalProgress}
        />

        <main className="flex-1 w-full">
          <HeroSection
            dataset={dataset}
            liveDelta={liveDelta}
            heroProgress={scrollState.heroProgress}
          />
          <LeaderboardSection dataset={dataset} liveDelta={liveDelta} />
          <SignalNoiseSection
            dataset={dataset}
            signalBeat={scrollState.signalBeat}
            reducedMotion={scrollState.reducedMotion}
          />
          <EcosystemSection dataset={dataset} />
          <MomentumSection
            dataset={dataset}
            momentumProgress={scrollState.momentumProgress}
          />
        </main>

        <footer className="w-full telemetry-surface border-t border-outline-variant">
          <div className="max-w-5xl mx-auto px-4 sm:px-6 py-5 flex flex-col sm:flex-row items-center justify-between gap-2 font-label text-xs text-on-surface-variant">
            <div className="text-center sm:text-left">
              数据源：GitHub REST API → Kafka 4.3.2 → Flink 2.3.1 → HDFS 3.5.0 / MySQL 8.4 · 周/月/年榜由 Hive 4.2.1 离线汇总
            </div>
            <div className="flex items-center gap-4 shrink-0">
              <span className="text-secondary font-semibold">
                {period === 'daily' ? 'LIVE' : 'BATCH'}
              </span>
              <span>{dataset.meta.resetNote}</span>
            </div>
          </div>
        </footer>
      </div>
    </div>
  );
}
