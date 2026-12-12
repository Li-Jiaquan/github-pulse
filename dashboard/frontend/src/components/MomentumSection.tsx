import { useEffect, useRef, useState, type KeyboardEvent, type PointerEvent } from 'react';
import type { PulseDataset, TrendPoint } from '../data/pulseData';
import { useLocale } from '../i18n';
import { useRevealed } from '../hooks/useRevealed';
import { PulseTrace } from './PulseTrace';

const format = (n: number) => n.toLocaleString('en-US');
function compact(n: number) {
  if (n >= 1e6) return Number((n / 1e6).toFixed(2)) + 'M';
  if (n >= 1e3) return Number((n / 1e3).toFixed(1)) + 'K';
  return String(n);
}
function ceiling(value: number) {
  if (!Number.isFinite(value) || value <= 0) return 10;
  const unit = Math.pow(10, Math.floor(Math.log10(value)) - 1);
  return Math.max(4, Math.ceil(value / (unit * 4)) * (unit * 4));
}
const describe = (point: TrendPoint, isEn: boolean) =>
  isEn
    ? `${point.time}, top repo ${point.topRepo}, cumulative heat ${format(point.heatScore)}, interval events ${format(point.eventVolume)}`
    : point.time + '，领涨项目 ' + point.topRepo + '，累计热度 ' + format(point.heatScore) +
      '，区间事件 ' + format(point.eventVolume) + ' 条';

interface PlotProps {
  data: TrendPoint[];
  index: number;
  playing: boolean;
  paused: boolean;
  isEn: boolean;
  seek: (index: number) => void;
}

function HistoryPlot({ data, index, playing, seek, paused, isEn }: PlotProps) {
  const { ref, revealed } = useRevealed<HTMLDivElement>();
  const last = data.length - 1;
  const topHeat = ceiling(Math.max(...data.map(point => point.heatScore)));
  const topVolume = ceiling(Math.max(...data.map(point => point.eventVolume)));
  const x = (i: number) => 100 * (i + 0.5) / data.length;
  const y = (i: number) => 100 * (1 - data[i].heatScore / topHeat);
  const path = data.map((_, i) => (i ? 'L' : 'M') + x(i) + ' ' + y(i)).join(' ');

  function pointAt(event: PointerEvent<HTMLDivElement>) {
    const rect = event.currentTarget.getBoundingClientRect();
    const raw = Math.floor(data.length * (event.clientX - rect.left) / rect.width);
    return Math.max(0, Math.min(last, raw));
  }
  function handleKeys(event: KeyboardEvent) {
    const keys: Record<string, number> = {
      ArrowRight: index + 1, ArrowUp: index + 1, ArrowLeft: index - 1, ArrowDown: index - 1,
      Home: 0, End: last, PageUp: index + 4, PageDown: index - 4,
    };
    if (keys[event.key] === undefined) return;
    event.preventDefault();
    seek(Math.max(0, Math.min(last, keys[event.key])));
  }

  return <div className={'history-plot' + (revealed ? ' revealed' : '') + (playing ? ' running' : '')}
    ref={ref} data-paused={paused ? '' : undefined} role="slider" tabIndex={0} aria-label={isEn ? 'Inspect heat and event volume across time' : '查看不同时间的热度和事件量'}
    aria-valuetext={describe(data[index], isEn)} aria-valuemin={0} aria-valuemax={last} aria-valuenow={index}
    onKeyDown={handleKeys} onPointerDown={event => {
      if (!event.isPrimary || event.button !== 0) return;
      event.currentTarget.setPointerCapture(event.pointerId);
      seek(pointAt(event));
    }}
    onPointerMove={event => {
      if (!event.isPrimary || playing) return;
      if (event.pointerType === 'mouse' || event.currentTarget.hasPointerCapture(event.pointerId)) {
        const next = pointAt(event);
        if (next !== index) seek(next);
      }
    }}>
    {[0, 1, 2, 3, 4].map(tick => <div key={tick} className="plot-rule" style={{ bottom: tick * 25 + '%' }}>
      <span>{compact(topHeat * tick / 4)}</span><span>{compact(topVolume * tick / 4)}</span>
    </div>)}
    <div className="plot-buckets">
      {data.map((point, i) => <div key={point.time} data-volume={point.eventVolume / topVolume} data-level={y(i) / 100}
        className={index === i ? 'bucket current' : 'bucket'}>
        <i style={{ height: (point.eventVolume / topVolume * 100) + '%', animationDelay: i * 40 + 'ms' }} />
        <span>{point.time}</span>
      </div>)}
    </div>
    <svg viewBox="0 0 100 100" preserveAspectRatio="none" className="plot-line" aria-hidden="true">
      <path className="heat-shadow" d={path} vectorEffect="non-scaling-stroke" />
      <path className="heat-line" d={path} vectorEffect="non-scaling-stroke" />
    </svg>
    {data.map((point, i) => <i key={point.time} className="plot-node"
      style={{ left: x(i) + '%', top: y(i) + '%' }} />)}
    <PulseTrace />
    <i className="plot-focus" style={{ left: x(index) + '%', top: y(index) + '%' }} />
  </div>;
}

type Mode = 'idle' | 'playing' | 'paused';

export function MomentumSection({ dataset }: { dataset: PulseDataset }) {
  const { locale } = useLocale();
  const isEn = locale === 'en';
  const section = useRef<HTMLElement>(null);
  const { trend, meta } = dataset;
  const peak = trend.reduce((top, point, i) => point.eventVolume > trend[top].eventVolume ? i : top, 0);
  const last = Math.max(0, trend.length - 1);
  const [index, setIndex] = useState(peak);
  const [quiet, setQuiet] = useState(false);
  const [mode, setMode] = useState<Mode>('idle');
  const playing = mode === 'playing';
  const safeIndex = Math.max(0, Math.min(last, index));
  const point = trend[safeIndex];
  const [owner, project] = point
    ? (point.topRepo.includes('/') ? point.topRepo.split('/') : ['github', point.topRepo])
    : ['github', '-'];

  useEffect(() => {
    setMode('idle');
    setIndex(peak);
  }, [trend, peak]);

  useEffect(() => {
    if (!playing) return;
    if (index >= last) {
      setMode('idle');
      return;
    }
    const timer = window.setTimeout(() => setIndex(index + 1), 1800);
    return () => window.clearTimeout(timer);
  }, [index, last, playing]);

  useEffect(() => {
    function pause() {
      setMode(current => current === 'playing' ? 'paused' : current);
    }
    const observer = new IntersectionObserver(([entry]) => {
      if (!entry.isIntersecting) pause();
    });
    const visible = () => { if (document.hidden) pause(); };
    document.addEventListener('visibilitychange', visible);
    observer.observe(section.current!);
    return () => {
      observer.disconnect();
      document.removeEventListener('visibilitychange', visible);
    };
  }, []);

  function togglePlay() {
    if (playing) {
      setMode('paused');
    } else {
      if (mode === 'idle' || index === last) setIndex(0);
      setMode('playing');
    }
  }

  function seek(next: number) {
    setMode('idle');
    setIndex(next);
  }

  if (!trend.length || !point) {
    return <section className="trend story-page" aria-labelledby="trend-heading" ref={section}>
      <div className="wrap">
        <div className="story-heading"><h2 id="trend-heading">{meta.trendTitle}<span>.</span></h2></div>
        <p className="empty">{isEn ? 'No momentum data for this period yet.' : '当前周期暂无走势数据。'}</p>
      </div>
    </section>;
  }

  return <section className="trend story-page" aria-labelledby="trend-heading" ref={section}>
    <div className="wrap">
      <div className="story-heading">
        <h2 id="trend-heading">{meta.trendTitle}<span>.</span></h2>
        <button type="button" className="playback" onClick={togglePlay} aria-pressed={playing}>
          <i>
            <svg viewBox="0 0 20 20" aria-hidden="true" fill="currentColor">
              <path d={playing ? 'M5 4h3v12H5zm7 0h3v12h-3z' : 'M5 3l12 7-12 7z'} />
            </svg>
          </i>
          {playing ? (isEn ? 'Pause' : '暂停回放') : mode === 'paused' ? (isEn ? 'Resume' : '继续回放') : (isEn ? 'Playback' : '时间回放')}
        </button>
      </div>
      <div className="time-readout">
        <div className="stamp-control">
          <strong className="time-stamp">{point.time}</strong>
          <button className="pulse-switch" type="button" aria-pressed={quiet} onClick={() => setQuiet(value => !value)}
            aria-label={quiet ? (isEn ? 'Resume pulse trace' : '继续脉搏动画') : (isEn ? 'Pause pulse trace' : '暂停脉搏动画')}
            title={quiet ? (isEn ? 'Resume pulse trace' : '继续脉搏动画') : (isEn ? 'Pause pulse trace' : '暂停脉搏动画')}>
            <svg viewBox="0 0 46 36" aria-hidden="true">
              <path className="beat-glyph" d="M1 18h9l4-6 6 20 6-29 6 22 4-7h9" stroke="currentColor" strokeWidth="2.7"
                strokeLinecap="round" strokeLinejoin="round" fill="none" />
              <path className="pause-glyph" fill="currentColor" d={quiet ? 'M16 6l19 12-19 12z' : 'M14 7h6v22h-6zM26 7h6v22h-6z'} />
            </svg>
          </button>
        </div>
        <div className="time-project"><span>{isEn ? 'Top Repo' : '领涨项目'}</span><b><small>{owner}/</small>{project}</b></div>
        <div className="time-heat"><span>{isEn ? 'Cumulative Heat' : '累计热度'}</span><b>{format(point.heatScore)}</b></div>
        <div className="time-volume"><span>{isEn ? 'Interval Events' : '区间事件量'}{peak === safeIndex && <em>{isEn ? 'Peak' : '峰值'}</em>}</span><b>{format(point.eventVolume)}</b></div>
      </div>
      <HistoryPlot paused={quiet} data={trend} index={safeIndex} seek={seek} playing={playing} isEn={isEn} />
      <div className="milestones" role="group" aria-label={isEn ? 'Milestones' : '关键时刻'}>
        {trend.map((pt, i) => pt.milestoneTitle &&
          <button type="button" key={pt.time} onClick={() => seek(i)} aria-pressed={safeIndex === i}
            aria-label={`${describe(pt, isEn)}. ${pt.milestoneTitle}. ${pt.milestoneNote}`}>
            <b>{pt.milestoneTitle}</b><span>{pt.milestoneNote}</span>
          </button>)}
      </div>
    </div>
  </section>;
}
