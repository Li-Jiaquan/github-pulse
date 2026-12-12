import { useId, useMemo, useState } from 'react';
import type { PulseDataset, LanguageItem } from '../data/pulseData';
import { useLocale } from '../i18n';
import { useRevealed } from '../hooks/useRevealed';
import { SWISS_TOOLTIP_BASE, type EChartsCoreOption } from '../lib/echarts';
import { EChartBox } from './EChartBox';

const metrics = { stars: 'Star 增量', repos: '活跃仓库' };
type Metric = keyof typeof metrics;
const format = (value: number) => value.toLocaleString('en-US');

const start = 105;
const sweep = 330;
function coordinate(radius: number, deg: number) {
  const radians = Math.PI * deg / 180;
  return [240 + radius * Math.cos(radians), 240 + radius * Math.sin(radians)];
}
function arc(radius: number, degrees = sweep) {
  return ['M', ...coordinate(radius, start), 'A', radius, radius, 0, degrees > 180 ? 1 : 0, 1,
    ...coordinate(radius, start + degrees)].join(' ');
}

interface OrbitProps {
  languages: LanguageItem[];
  mode: Metric;
  metricLabel: string;
  active: LanguageItem;
  selected: string | null;
  preview: (name: string | null) => void;
  toggle: (name: string) => void;
}

function LanguageOrbit({ languages, active, selected, mode, metricLabel, preview, toggle }: OrbitProps) {
  const uid = useId().replace(/:/g, '');
  const { ref, revealed } = useRevealed<HTMLDivElement>();

  const maxVal = Math.max(1, languages[0]?.[mode] ?? 1);
  return <div className={'language-orbit' + (revealed ? ' revealed' : '')} ref={ref} aria-hidden="true">
    <i className="registration" />
    <svg viewBox="0 0 480 480" fill="none" onPointerLeave={() => preview(null)}>
      <circle cx="240" cy="240" r="232" stroke="#9ba093" strokeWidth="4" strokeDasharray="1 11.15" />
      {languages.map((item, i) => {
        // A common angle scale allows direct comparison between different radii.
        const radius = 214 - i * 21;
        const angle = Math.max(4, sweep * item[mode] / maxVal);
        const [x, y] = coordinate(radius, start + angle);
        const maskId = uid + '-trace-' + i;
        return <g key={item.language} data-angle={angle} data-radius={radius}
          data-selected={item.language === selected ? '' : undefined} className={'language-track' + (active === item ? ' picked' : '')}
          onPointerEnter={event => { if (event.pointerType === 'mouse') preview(item.language); }}
          onClick={() => toggle(item.language)}>
          <path d={arc(radius)} stroke="var(--line)" strokeWidth="1" />
          <mask id={maskId} maskUnits="userSpaceOnUse" x="0" y="0" width="480" height="480">
            <path className="orbit-draw" d={arc(radius)} pathLength="1" stroke="white"
              strokeWidth="20" strokeDasharray="1 1" style={{ animationDelay: i * 55 + 'ms' }} />
          </mask>
          <g mask={'url(#' + maskId + ')'} stroke="currentColor" strokeWidth="3.8"
            strokeLinecap="round" strokeDasharray=".01 5.35">
            {[-5,0,5].map(offset => <path key={offset} d={arc(radius + offset, angle)} />)}
          </g>
          <circle className="orbit-stop" cx={x} cy={y} r="6.4" fill="currentColor" stroke="var(--paper)" strokeWidth="2" />
          <text x="240" y={240 + radius} textAnchor="middle" dominantBaseline="central" fill="currentColor">
            0{i + 1}
          </text>
          <path d={arc(radius, 359.99)} stroke="transparent" strokeWidth="20.95" />
        </g>;
      })}
    </svg>
    <div className="orbit-center">
      <b>{active.language}</b>
      <strong className={active[mode] > 999999 ? 'long' : ''}>{format(active[mode])}</strong>
      <span>{metricLabel}</span>
    </div>
  </div>;
}

function RisingSparkline({ values, todayLabel }: { values: number[]; todayLabel: string }) {
  const option = useMemo<EChartsCoreOption>(() => ({
    animation: false,
    grid: { left: 4, right: 5, top: 6, bottom: 3 },
    tooltip: {
      ...SWISS_TOOLTIP_BASE, trigger: 'axis', confine: true, appendToBody: false,
      padding: [2, 5], valueFormatter: (n: number) => '+' + n,
      formatter: (params: { name: string; value: number }[]) => params[0].name + ' +' + params[0].value,
    },
    xAxis: { type: 'category', show: false, boundaryGap: false,
      data: values.map((_, i) => i === values.length - 1 ? todayLabel : 'D-' + (values.length - 1 - i)) },
    yAxis: { type: 'value', show: false, scale: true },
    series: [{
      type: 'line',
      data: values.map((value, i) => ({ value, symbolSize: i === values.length - 1 ? 6 : 0 })),
      symbol: 'circle', lineStyle: { color: '#181b19', width: 1.65 }, itemStyle: { color: '#f14b1d' },
    }],
  }), [values, todayLabel]);
  return <EChartBox option={option} className="rise-line" />;
}

export function EcosystemSection({ dataset }: { dataset: PulseDataset }) {
  const { locale } = useLocale();
  const isEn = locale === 'en';
  const [mode, setMode] = useState<Metric>('stars');
  const [selected, select] = useState<string | null>(null);
  const [hovered, preview] = useState<string | null>(null);
  const metricLabels: Record<Metric, string> = {
    stars: dataset.languageMetricLabel ?? (isEn ? 'Star Growth' : metrics.stars),
    repos: isEn ? 'Active Repos' : metrics.repos,
  };
  const sorted = useMemo(() => [...dataset.languages].sort((a, b) => b[mode] - a[mode]), [dataset.languages, mode]);
  const active = sorted.find(item => item.language === (hovered ?? selected)) ?? sorted[0];
  const rising = dataset.risingRepos.filter(item => !selected || item.language === selected);
  const topics = dataset.topics.filter(item => !selected || !item.languages.length || item.languages.includes(selected));
  const related = dataset.ranking.filter(repo => repo.language === selected);
  const toggle = (name: string) => select(current => current === name ? null : name);

  return <section className="ecosystem wrap" aria-labelledby="eco-heading">
    <div className="story-heading">
      <h2 id="eco-heading">{isEn ? 'Tech Ecosystem' : '技术风向'}<span>.</span></h2>
      <div className="metric-tabs" role="group" aria-label={isEn ? 'Language ranking metric' : '语言排名指标'}>
        {(['stars', 'repos'] as const).map(key => <button type="button" key={key} aria-pressed={mode === key}
          onClick={() => setMode(key)}>{metricLabels[key]}</button>)}
      </div>
    </div>
    <div className="eco-grid">
      <div className="language-comparison">
        {active && <LanguageOrbit languages={sorted} active={active} selected={selected} mode={mode} metricLabel={metricLabels[mode]} preview={preview} toggle={toggle} />}
        <div className="language-key">
          <div className="eco-heading">
            <h3>{isEn ? 'Languages' : '编程语言'}</h3>
            {selected
              ? <button type="button" onClick={() => { select(null); preview(null); }}>{isEn ? 'Clear ×' : '清除筛选 ×'}</button>
              : <span>{isEn ? 'Click to filter' : '点选筛选'}</span>}
          </div>
          {sorted.map((item, i) =>
            <button type="button" className={'language' + (item === active ? ' picked' : '')} key={item.language}
              aria-pressed={item.language === selected} onClick={() => toggle(item.language)}
              onPointerEnter={e => { if (e.pointerType === 'mouse') preview(item.language); }}
              onPointerLeave={() => preview(null)} onFocus={e => { if (e.target.matches(':focus-visible')) preview(item.language); }}
              onBlur={() => preview(null)}>
              <small>0{i + 1}</small><b>{item.language}</b><span>{format(item[mode])}</span>
            </button>)}
        </div>
      </div>
      <div className="rising-list" aria-live="polite">
        <div className="eco-heading">
          <h3>{selected && <em>{selected} </em>}{isEn ? 'Rising Stars' : '开源新星'}</h3><span>{isEn ? 'Stars / Day' : '日均新增 Star'}</span>
        </div>
        {rising.map(repo => {
          const [owner, project] = repo.name.split('/');
          return <div className="rising" key={repo.id} data-line={repo.sparkline.join(',')}>
            <div>
              <a href={repo.url} target="_blank" rel="noopener noreferrer"><span>{owner}/</span>{project}</a>
              <small>{repo.language} · Fork / Star {repo.forkStarRatio.toFixed(2)}</small>
            </div>
            <RisingSparkline values={repo.sparkline} todayLabel={isEn ? 'Today' : '当日'} />
            <strong>+{format(repo.starsPerDay)}</strong>
          </div>;
        })}
        {!rising.length && <p className="empty">{isEn ? `No ${selected} repositories in the top 5 rising stars.` : `新星榜前五名中暂无 ${selected} 项目。`}</p>}
        {selected && related.length > 0 && <div className="related">
          <h4>{isEn ? `${selected} in Leaderboard` : `热榜中的 ${selected} 项目`}</h4>
          {related.map(repo => <a key={repo.id} href={repo.url} target="_blank" rel="noopener noreferrer">
            {repo.name}<span>{isEn ? `#${repo.rank}` : `第 ${repo.rank} 名`}</span>
          </a>)}
        </div>}
        {selected && <button type="button" className="all-languages" onClick={() => select(null)}>{isEn ? 'View all languages' : '查看全部语言'}</button>}
      </div>
    </div>
    <div className="topics">
      <h3>{isEn ? 'Hot Topics' : '热门话题'}</h3>
      <ul>{topics.map(topic => <li key={topic.tag}><span>#</span>{topic.tag} <b>{topic.count}</b></li>)}</ul>
    </div>
  </section>;
}
