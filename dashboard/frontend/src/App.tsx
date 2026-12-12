import { useCallback, useEffect, useLayoutEffect, useState } from 'react';
import { buildPulseDataset, type PeriodKey, type PulseDataset } from './data/pulseData';
import { adaptApiDashboard, type ApiDashboardResponse } from './data/apiAdapter';
import { SceneTransitions } from './components/SceneTransitions';
import { ClosingSection } from './components/ClosingSection';
import { HeaderNav } from './components/HeaderNav';
import { HeroSection } from './components/HeroSection';
import { LeaderboardSection } from './components/LeaderboardSection';
import { EcosystemSection } from './components/EcosystemSection';
import { MomentumSection } from './components/MomentumSection';

function fallbackDataset(period: PeriodKey, filtered: boolean): PulseDataset {
  return {
    ...buildPulseDataset(period, filtered),
    sourceMode: 'fallback',
    languageMetricLabel: period === 'daily' ? 'Star 增量' : '综合热度',
  };
}

export default function App() {
  const [period, setPeriod] = useState<PeriodKey>('daily');
  const [filtered, setFiltered] = useState(true);
  const [refreshTick, setRefreshTick] = useState(0);
  const [dataset, setDataset] = useState<PulseDataset>(() => fallbackDataset('daily', true));
  const toggle = () => setFiltered(value => !value);
  const retry = useCallback(() => setRefreshTick(n => n + 1), []);

  useEffect(() => {
    const controller = new AbortController();
    let active = true;

    async function load() {
      try {
        const resp = await fetch(
          `/api/dashboard?period=${encodeURIComponent(period)}&bot_filtered=${filtered ? 1 : 0}`,
          { signal: controller.signal, headers: { Accept: 'application/json' } },
        );
        if (!resp.ok) {
          throw new Error(`HTTP ${resp.status}`);
        }
        const payload = (await resp.json()) as ApiDashboardResponse;
        if (active) {
          setDataset(adaptApiDashboard(payload, period, filtered));
        }
      } catch (err) {
        if ((err as Error)?.name === 'AbortError') return;
        if (active) {
          setDataset(fallbackDataset(period, filtered));
        }
      }
    }

    load();
    const timer = window.setInterval(() => {
      if (!document.hidden) load();
    }, 60_000);

    return () => {
      active = false;
      controller.abort();
      window.clearInterval(timer);
    };
  }, [period, filtered, refreshTick]);

  useLayoutEffect(() => {
    if (!location.hash || window.scrollY !== 0) return;
    const chapter = document.getElementById(location.hash.slice(1));
    if (chapter?.matches('#overview, #flow, #ranking, #ecosystem, #trend, #ending')) {
      chapter.scrollIntoView({ behavior: 'instant', block: 'start' });
    }
  }, []);

  return (
    <>
      <HeaderNav period={period} onPeriodChange={setPeriod} filtered={filtered} toggle={toggle} />
      <main>
        <HeroSection dataset={dataset} toggle={toggle} onRetry={retry} />
        <LeaderboardSection dataset={dataset} />
        <div className="chapter" id="ecosystem">
          <div className="pin-space"><div className="exit-pin">
            <div className="story-page ecosystem-page"><EcosystemSection dataset={dataset} /></div>
          </div></div>
        </div>
        <div className="chapter" id="trend">
          <div className="pin-space"><div className="exit-pin">
            <MomentumSection dataset={dataset} />
          </div></div>
        </div>
      </main>
      <div id="ending"><div className="pin-space"><ClosingSection dataset={dataset} /></div></div>
      <SceneTransitions />
    </>
  );
}
