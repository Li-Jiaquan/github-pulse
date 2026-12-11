interface ChapterRailProps {
  activeChapter: number;
  globalProgress: number;
}

const CHAPTERS = [
  { id: 'chapter-00', num: '00', label: '今日脉搏' },
  { id: 'chapter-01', num: '01', label: '今日热榜' },
  { id: 'chapter-02', num: '02', label: '信号降噪' },
  { id: 'chapter-03', num: '03', label: '风向新星' },
  { id: 'chapter-04', num: '04', label: '热度走势' },
];

export function ChapterRail({ activeChapter, globalProgress }: ChapterRailProps) {
  return (
    <aside
      aria-label="叙事章节导航"
      className="hidden xl:flex fixed right-6 top-1/2 -translate-y-1/2 z-40 flex-col gap-3 telemetry-surface border border-outline-variant/75 rounded-xl px-3.5 py-4"
    >
      <div className="relative flex flex-col gap-3">
        {/* Continuous vertical telemetry spine */}
        <div
          aria-hidden="true"
          className="absolute left-[2.5px] top-2 bottom-2 w-px bg-outline-variant/60 overflow-hidden"
        >
          <div
            className="w-full h-full bg-primary origin-top transition-transform duration-150 ease-out"
            style={{ transform: `scaleY(${Math.max(0.05, globalProgress)})` }}
          />
        </div>

        {CHAPTERS.map((ch, idx) => {
          const isActive = activeChapter === idx;
          const isPast = activeChapter > idx;
          return (
            <a
              key={ch.id}
              href={`#${ch.id}`}
              className={`relative z-10 flex items-center gap-2.5 text-xs transition-colors duration-200 ${
                isActive
                  ? 'text-primary font-semibold'
                  : 'text-on-surface-variant hover:text-on-surface'
              }`}
            >
              <span
                className={`w-1.5 h-1.5 rounded-full transition-transform duration-200 ${
                  isActive
                    ? 'bg-on-tertiary-container scale-150'
                    : isPast
                      ? 'bg-primary scale-100'
                      : 'bg-outline-variant scale-100'
                }`}
              />
              <span className="font-label text-[11px] tabular-nums">{ch.num}</span>
              <span>{ch.label}</span>
            </a>
          );
        })}
      </div>

      <div className="pt-2 border-t border-outline-variant/50 flex items-center justify-between font-label text-[10px] text-on-surface-variant tabular-nums">
        <span>PROGRESS</span>
        <span className="text-on-surface font-semibold">{Math.round(globalProgress * 100)}%</span>
      </div>
    </aside>
  );
}
