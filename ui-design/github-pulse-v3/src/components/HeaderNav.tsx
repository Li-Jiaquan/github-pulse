import type { PeriodKey } from '../data/pulseData';

interface HeaderNavProps {
  period: PeriodKey;
  onPeriodChange: (p: PeriodKey) => void;
  botFiltered: boolean;
  onBotToggle: () => void;
  latencyMs: number;
  scrollProgress: number;
}

const PERIODS: { key: PeriodKey; label: string }[] = [
  { key: 'daily', label: '实时日榜' },
  { key: 'weekly', label: '周榜' },
  { key: 'monthly', label: '月榜' },
  { key: 'yearly', label: '年榜' },
];

export function HeaderNav({
  period,
  onPeriodChange,
  botFiltered,
  onBotToggle,
  latencyMs,
  scrollProgress,
}: HeaderNavProps) {
  const activeIdx = PERIODS.findIndex((p) => p.key === period);

  return (
    <header className="sticky top-0 z-50 w-full bg-surface-container-lowest/90 backdrop-blur-md border-b border-outline-variant/80">
      <div className="max-w-5xl mx-auto px-4 sm:px-6 h-14 flex items-center justify-between gap-3">
        {/* Brand + Live Status */}
        <div className="flex items-center gap-3 min-w-0">
          <a href="#chapter-00" className="flex items-center gap-2.5 shrink-0 group">
            <div className="w-7 h-7 rounded bg-primary flex items-center justify-center shrink-0 transition-transform duration-200 group-hover:scale-105">
              <svg
                className="w-4 h-4 text-on-primary"
                fill="none"
                stroke="currentColor"
                strokeWidth="2.2"
                viewBox="0 0 24 24"
              >
                <path d="M3 12h4l3-9 4 18 3-9h4" strokeLinecap="square" strokeLinejoin="miter" />
              </svg>
            </div>
            <span className="text-base font-headline font-bold tracking-tight text-on-surface">
              GitHub Pulse
            </span>
          </a>
          <span className="hidden sm:inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full bg-surface-container-low border border-outline-variant/60 font-label text-[11px] font-medium text-secondary tabular-nums">
            <span className="w-1.5 h-1.5 rounded-full bg-secondary animate-pulse" />
            {period === 'daily' ? `LIVE · ${latencyMs} ms` : 'BATCH · SPARK'}
          </span>
        </div>

        {/* Center: Period Switcher with sliding pill */}
        <nav
          aria-label="榜单周期切换"
          className="hidden md:grid grid-cols-4 relative bg-surface-container-low p-1 rounded-lg border border-outline-variant/50 w-[264px]"
        >
          <span
            aria-hidden="true"
            className="absolute top-1 bottom-1 left-1 rounded bg-surface-container-lowest border border-outline-variant/70 transition-transform duration-300 ease-out pointer-events-none"
            style={{
              width: 'calc(25% - 2px)',
              transform: `translateX(${activeIdx * 100}%)`,
            }}
          />
          {PERIODS.map((p) => {
            const isActive = p.key === period;
            return (
              <button
                key={p.key}
                type="button"
                onClick={() => onPeriodChange(p.key)}
                aria-pressed={isActive}
                className={`relative z-10 py-1 rounded text-xs font-headline text-center transition-colors duration-200 ${
                  isActive
                    ? 'font-semibold text-primary'
                    : 'text-on-surface-variant hover:text-on-surface'
                }`}
              >
                {p.label}
              </button>
            );
          })}
        </nav>

        {/* Right: Bot Filter Toggle */}
        <button
          aria-checked={botFiltered}
          onClick={onBotToggle}
          role="switch"
          type="button"
          className="flex items-center gap-2 px-3 py-1.5 rounded-lg bg-surface-container-low border border-outline-variant/60 hover:bg-surface-container transition-colors shrink-0"
        >
          <span className="text-xs font-medium text-on-surface">过滤 Bot</span>
          <span
            className={`w-7 h-4 rounded-full flex items-center p-0.5 transition-colors duration-200 ${
              botFiltered ? 'bg-secondary' : 'bg-outline-variant'
            }`}
          >
            <span
              className={`w-3 h-3 rounded-full bg-on-secondary transition-transform duration-200 ${
                botFiltered ? 'translate-x-3' : 'translate-x-0'
              }`}
            />
          </span>
        </button>
      </div>

      {/* Mobile Period Bar */}
      <div className="md:hidden border-t border-outline-variant/50 px-4 py-1.5 flex items-center justify-between gap-1 bg-surface-container-lowest/95">
        {PERIODS.map((p) => {
          const isActive = p.key === period;
          return (
            <button
              key={p.key}
              type="button"
              onClick={() => onPeriodChange(p.key)}
              className={`flex-1 py-1 rounded text-xs font-headline transition-colors ${
                isActive
                  ? 'bg-primary text-on-primary font-semibold'
                  : 'text-on-surface-variant hover:text-on-surface'
              }`}
            >
              {p.label}
            </button>
          );
        })}
      </div>

      {/* GPU-accelerated Scroll Progress Bar */}
      <div className="w-full h-[3px] bg-surface-container overflow-hidden">
        <div
          className="h-full w-full bg-primary origin-left transition-transform duration-100 ease-out"
          style={{ transform: `scaleX(${Math.max(0.03, scrollProgress)})` }}
        />
      </div>
    </header>
  );
}
