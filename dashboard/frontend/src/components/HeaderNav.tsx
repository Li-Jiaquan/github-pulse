import { useEffect, useState } from 'react';
import type { PeriodKey } from '../data/pulseData';

const links = [
  ['overview', '概览'], ['flow', '事件流'], ['ranking', '开源热榜'],
  ['ecosystem', '技术风向'], ['trend', '热度走势'],
];

export function Arrow({ up = false }: { up?: boolean }) {
  return <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor"
    strokeWidth="1.8" aria-hidden="true" style={{ transform: up ? 'rotate(180deg)' : undefined }}>
    <path d="M12 3v17m-7-7 7 7 7-7" />
  </svg>;
}

interface HeaderProps {
  period: PeriodKey;
  onPeriodChange: (period: PeriodKey) => void;
  filtered: boolean;
  toggle: () => void;
}

export function HeaderNav({ period, onPeriodChange, filtered, toggle }: HeaderProps) {
  const [active, setActive] = useState('overview');
  const [expanded, setExpanded] = useState(false);
  useEffect(() => {
    const targets = links.map(([id]) => document.getElementById(id)!);
    let frame = 0;
    const update = () => {
      frame = 0;
      const current = targets.filter(el => el.getBoundingClientRect().top <= innerHeight * 0.32);
      setActive(current[current.length - 1]?.id ?? 'overview');
    };
    const schedule = () => { if (!frame) frame = requestAnimationFrame(update); };
    const observer = new ResizeObserver(schedule);
    observer.observe(document.body);
    window.addEventListener('scroll', schedule, { passive: true });
    window.addEventListener('resize', schedule);
    update();
    return () => {
      window.removeEventListener('scroll', schedule);
      window.removeEventListener('resize', schedule);
      cancelAnimationFrame(frame);
      observer.disconnect();
    };
  }, []);

  return (
    <header onKeyDown={e => { if (e.key === 'Escape') setExpanded(false); }}
      onBlur={e => { if (!e.currentTarget.contains(e.relatedTarget)) setExpanded(false); }}>
      <div className="wrap mast">
        <a href="#overview" className="sr-only">跳至主内容</a>
        <a className="brand" href="#overview" onClick={() => setExpanded(false)}>
          <svg width="34" height="34" viewBox="0 0 36 36" aria-hidden="true">
            <rect width="36" height="36" rx="9" fill="currentColor"/>
            <path d="M4 18h7l4-11 6 22 4-11h7" fill="none" stroke="white" strokeWidth="2.5" strokeLinejoin="round" />
          </svg>
          GitHub Pulse
        </a>
        <nav id="chapters" aria-label="章节" className={expanded ? 'open' : ''}>
          {links.map(([id, name]) => <a key={id} href={'#' + id} onClick={() => setExpanded(false)}
            aria-current={active === id ? 'location' : undefined}>{name}</a>)}
        </nav>
        <div className="tools">
          <label className="period">
            <select value={period} onChange={e => onPeriodChange(e.target.value as PeriodKey)} aria-label="统计周期">
              <option value="daily">日榜</option><option value="weekly">周榜</option>
              <option value="monthly">月榜</option><option value="yearly">年榜</option>
            </select>
            <svg viewBox="0 0 12 8" aria-hidden="true"><path d="m1 1 5 5 5-5" /></svg>
          </label>
          <button type="button" className="filter" role="switch" aria-checked={filtered} onClick={toggle}>
            过滤 Bot <i />
          </button>
          <button type="button" className="menu" aria-label="章节导航" aria-controls="chapters" aria-expanded={expanded}
            onClick={() => setExpanded(value => !value)}>
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
              <path d={expanded ? 'M5 5l14 14M19 5 5 19' : 'M2 7h20M2 16h20'} />
            </svg>
          </button>
        </div>
      </div>
    </header>
  );
}
