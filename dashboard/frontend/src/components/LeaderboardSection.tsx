import { useEffect, useLayoutEffect, useMemo, useRef, useState, type CSSProperties, type KeyboardEvent } from 'react';
import type { PulseDataset, RepoRankItem } from '../data/pulseData';
import { useLocale } from '../i18n';
import { cardTiming, useCardDeck } from '../hooks/useCardDeck';
import { SWISS_TOOLTIP_BASE, type EChartsCoreOption } from '../lib/echarts';
import { EChartBox } from './EChartBox';
import { ProjectPrint, printFor } from './ProjectPrint';

const formatted = (n: number) => n.toLocaleString('en-US');
const padded = (n: number) => String(n).padStart(2, '0');

function MomentumLine({ repo, seriesName }: { repo: RepoRankItem; seriesName: string }) {
  const option = useMemo<EChartsCoreOption>(() => ({
    animation: false,
    grid: { left: 5, right: 5, top: 6, bottom: 6 },
    tooltip: { ...SWISS_TOOLTIP_BASE, trigger: 'axis', confine: true },
    xAxis: {
      type: 'category', show: false, boundaryGap: false,
      data: repo.sparkline.map((_, i) => padded(i * 2) + ':00'),
    },
    yAxis: { type: 'value', show: false, scale: true },
    series: [{
      type: 'line', name: seriesName, showSymbol: false, data: repo.sparkline,
      lineStyle: { width: 2, color: '#f14b1d' }, itemStyle: { color: '#f14b1d' },
      areaStyle: { color: 'rgba(241,75,29,.12)' },
    }],
  }), [repo, seriesName]);
  return <EChartBox className="card-graph" option={option} />;
}

function LinkArrow() {
  return <svg viewBox="0 0 20 20" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.75">
    <path d="M4 16 16 4M5 4h11v11" />
  </svg>;
}

function RankMove({ repo, isEn }: { repo: RepoRankItem; isEn: boolean }) {
  const amount = repo.prevRank - repo.rank;
  if (!amount) return null;
  const label = isEn
    ? `${amount > 0 ? 'Up' : 'Down'} ${Math.abs(amount)}`
    : `${amount > 0 ? '上升' : '下降'}${Math.abs(amount)}名`;
  return <span className="rank-move" aria-label={label}>
    <svg viewBox="0 0 10 14" aria-hidden="true" style={{ transform: amount < 0 ? 'rotate(180deg)' : undefined }}>
      <path d="M5 13V2M1 6l4-4 4 4" fill="none" stroke="currentColor" strokeWidth="1.6" />
    </svg>{Math.abs(amount)}
  </span>;
}

interface ProjectCardProps {
  repo: RepoRankItem;
  depth: number;
  outgoing: boolean;
  visible: boolean;
  paused: boolean;
}

function ProjectCard({ repo, depth, outgoing, visible, paused }: ProjectCardProps) {
  const { locale } = useLocale();
  const isEn = locale === 'en';
  const active = depth === 0;
  const [flipped, setFlipped] = useState(false);
  const back = (active || outgoing) && flipped;
  const surface = useRef<HTMLButtonElement>(null);
  const [keepPlot, setKeepPlot] = useState(false);
  const [owner, project] = repo.name.split('/');
  const metrics = [
    { label: 'Star', value: repo.starDelta, prefix: '+' },
    { label: 'Fork', value: repo.forkDelta, prefix: '+' },
    { label: 'PR / Push', value: repo.prPush, prefix: '' },
  ];
  const total = metrics.reduce((sum, item) => sum + item.value, 0);
  // A card keeps its own resting angle, even when lifted from the bottom.
  const slot = useRef(repo.rank).current;
  const pair = Math.ceil(slot / 2);
  const side = slot % 2 === 1 ? -1 : 1;
  const style = {
    '--depth': depth,
    '--rest': 'translate(' + (side * pair * .47) + '%, ' + (-pair * .26) + '%) rotate(' + (side * pair * 1.04) + 'deg)',
  } as CSSProperties;

  useLayoutEffect(() => { if (!active && !outgoing) setFlipped(false); }, [active, outgoing]);
  useEffect(() => {
    // The outgoing face is visible until it turns edge-on.
    if (back) setKeepPlot(true);
    else if (keepPlot) {
      const timer = window.setTimeout(() => setKeepPlot(false), cardTiming.flip * .6);
      return () => clearTimeout(timer);
    }
  }, [back, keepPlot]);
  const turn = () => { if (active) setFlipped(value => !value); };
  return (
    <article className={'project-card ' + (active ? 'dealt' : outgoing ? 'under outgoing' : 'under')}
      data-color={printFor(repo.id).paper} data-depth={depth} style={style}
      onKeyDown={event => {
        if (back && event.key === 'Escape') {
          setFlipped(false);
          surface.current?.focus({ preventScroll: true });
        }
      }}
      aria-label={isEn ? `Rank ${repo.rank}, ${repo.name}` : '第 ' + repo.rank + ' 名，' + repo.name} aria-hidden={!active}
      ref={node => { if (node) node.inert = !active; }}>
      <button type="button" className="card-surface" ref={surface} aria-pressed={back} tabIndex={active ? 0 : -1}
        aria-label={isEn ? `${project}, ${back ? 'flip to summary' : 'flip to activity mix and momentum'}` : project + (back ? '，翻回项目简介' : '，翻看活动构成和动能曲线')} onClick={turn} />
      <div className={'card-rotor' + (back ? ' show-back' : '')}>
        <div className="card-side card-front" ref={node => { if (node) node.inert = back; }}>
          <div className="card-art">
            <ProjectPrint id={repo.id} foreground={depth < 2} visible={visible} animate={active && !back && !paused} />
            <div className="card-corner">
              <strong>{padded(repo.rank)}</strong>
              <span>{repo.language}</span>
            </div>
          </div>
          <div className="card-caption">
            <span>{owner} /</span>
            <h3>{project}</h3>
            <p>{repo.summary}</p>
          </div>
          <dl className="card-stats">
            {metrics.map(item => <div key={item.label}>
              <dt>{item.label}</dt><dd>{item.prefix}{formatted(item.value)}</dd>
            </div>)}
          </dl>
        </div>
        <div className="card-side card-reverse" ref={node => { if (node) node.inert = !back; }}>
          <div className="card-corner"><strong>{padded(repo.rank)}</strong><span>{repo.language}</span></div>
          <h3>{project}</h3>
          <div className="card-mix">
            <b>{isEn ? 'Activity Mix' : '活动构成'}</b>
            <div className="mix-bar">{metrics.map(item => <i key={item.label} style={{ flexGrow: item.value }} />)}</div>
            <dl>{metrics.map(item => <div key={item.label}>
              <dt>{item.label}</dt><dd>{total > 0 ? (100 * item.value / total).toFixed(1) : '0.0'}%</dd>
            </div>)}</dl>
          </div>
          <div className="card-momentum">
            <b>{isEn ? 'Momentum Trend' : '动能趋势曲线'}</b>
            <div className="momentum-plot" data-line={repo.sparkline.join(',')} onClick={turn}>
              {(back || keepPlot) && <MomentumLine repo={repo} seriesName={isEn ? 'Momentum' : '动能指数'} />}
            </div>
            <div className="momentum-ends">
              <span>00:00 · {repo.sparkline[0]}</span>
              <span>{padded((repo.sparkline.length - 1) * 2)}:00 · {repo.sparkline[repo.sparkline.length - 1]}</span>
            </div>
          </div>
          <a className="visit-link" href={repo.url} target="_blank" rel="noopener noreferrer">{isEn ? 'Visit Repo' : '访问仓库'}<LinkArrow /></a>
        </div>
      </div>
    </article>
  );
}

export function LeaderboardSection({ dataset }: { dataset: PulseDataset }) {
  const { locale } = useLocale();
  const isEn = locale === 'en';
  const { ranking, meta } = dataset;
  const deck = useCardDeck(ranking.map(repo => repo.id));
  const { index, order, drawing } = deck;
  const current = ranking[index] ?? ranking[0];
  const [paused, setPaused] = useState(false);
  const [showList, setShowList] = useState(false);
  const listToggle = useRef<HTMLButtonElement>(null);
  const focusCard = useRef(false);
  const swipeArea = useRef<HTMLDivElement>(null);
  const touch = useRef<{ x: number; y: number } | null>(null);
  const [winner, runnerUp] = ranking;
  const gap = winner && runnerUp && runnerUp.heatScore > 0
    ? (100 * (winner.heatScore / runnerUp.heatScore - 1)).toFixed(1)
    : '0.0';
  const moved = ranking.filter(item => item.rank !== item.prevRank).length;

  useLayoutEffect(() => {
    if (!focusCard.current) return;
    focusCard.current = false;
    deck.stage.current?.querySelector<HTMLButtonElement>('.dealt .card-surface')?.focus({ preventScroll: true });
  }, [index, deck.stage]);

  useEffect(() => {
    const compact = matchMedia('(max-width: 840px), (max-aspect-ratio: 4/5)');
    const restore = () => { if (!compact.matches) setShowList(false); };
    compact.addEventListener('change', restore);
    return () => compact.removeEventListener('change', restore);
  }, []);

  useEffect(() => {
    const area = swipeArea.current!;
    // Only claim a deliberate sideways drag. Leave vertical scrolling and pinch zoom to the browser.
    const horizontal = (event: TouchEvent) => {
      if (!event.cancelable || !touch.current || event.touches.length !== 1) return;
      const finger = event.touches[0];
      const dx = Math.abs(finger.clientX - touch.current.x);
      const dy = Math.abs(finger.clientY - touch.current.y);
      if (dx > Math.max(6, dy * 1.6)) event.preventDefault();
    };
    area.addEventListener('touchmove', horizontal, { passive: false });
    return () => area.removeEventListener('touchmove', horizontal);
  }, []);

  function choose(next: number) {
    if (next < 0 || next >= ranking.length) return;
    deck.select(next);
    if (showList) {
      setShowList(false);
      listToggle.current?.focus({ preventScroll: true });
    }
  }

  function onKeyDown(event: KeyboardEvent<HTMLElement>) {
    if (event.key === 'Escape' && showList) {
      setShowList(false);
      listToggle.current?.focus({ preventScroll: true });
    }
    if (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight') return;
    event.preventDefault();
    const next = index + (event.key === 'ArrowLeft' ? -1 : 1);
    if (next < 0 || next >= ranking.length) return;
    const target = event.target as HTMLElement;
    if (target.closest('.index-item')) {
      deck.section.current?.querySelectorAll<HTMLButtonElement>('.index-item')[next]?.focus({ preventScroll: true });
    } else if (target.closest('.project-card,.card-arrows')) {
      focusCard.current = true;
    }
    choose(next);
  }

  if (!ranking.length || !current) {
    return (
      <section id="ranking" ref={deck.section} aria-labelledby="rank-heading" className="ranking-story manual">
        <div className="pin-space"><div className="rank-stage" ref={deck.stage} tabIndex={-1}>
          <div className="wrap rank-layout">
            <div className="rank-heading"><h2 id="rank-heading">{meta.leaderboardTitle}<span>.</span></h2></div>
            <p className="empty">{isEn ? 'No ranking data for this period yet.' : '当前周期暂无排行数据，等待采集与计算任务写入。'}</p>
          </div>
        </div></div>
      </section>
    );
  }

  return (
    <section id="ranking" ref={deck.section} aria-labelledby="rank-heading" onKeyDown={onKeyDown}
      className={'ranking-story' + (deck.manual ? ' manual' : '')}>
      <div className="pin-space"><div className={'rank-stage' + (showList ? ' show-index' : '')} ref={deck.stage} tabIndex={-1}>
        <div className="wrap rank-layout">
          <div className="rank-heading">
            <h2 id="rank-heading">{meta.leaderboardTitle}<span>.</span></h2>
            <button type="button" className="list-toggle" ref={listToggle} aria-expanded={showList} aria-controls="rank-index"
              onClick={() => setShowList(value => !value)}>{showList ? (isEn ? 'Back to Cards' : '返回卡片') : (isEn ? 'Full List' : '完整榜单')}</button>
          </div>
          <div className="rank-index" id="rank-index">
            <div className="index-head">
              <span>{isEn ? 'Rank' : '排名'}</span><span>{isEn ? 'Repository' : '开源项目'}</span><span>{isEn ? 'Heat Score' : '综合热度'}</span>
            </div>
            <ol>
              {ranking.map((repo, i) => {
                const [owner, project] = repo.name.split('/');
                return <li key={repo.id}>
                  <button type="button" className="index-item" onClick={() => choose(i)} aria-pressed={index === i}>
                    <span className="index-rank">{padded(repo.rank)}</span>
                    <span className="index-name"><span>{owner}/</span><b>{project}</b></span>
                    <span className="index-value"><RankMove repo={repo} isEn={isEn} />{formatted(repo.heatScore)}</span>
                  </button>
                </li>;
              })}
            </ol>
            <details className="method">
              <summary>{isEn ? 'Methodology' : '排名说明'}</summary>
              <p>
                {isEn
                  ? `Heat combines Stars, Forks, PRs, and Pushes. ${winner.name} leads #2 by ${gap}%. Toggling Bot filtering shifts ${moved} repositories; arrows show rank change vs. the opposite mode.`
                  : `热度综合考虑 Star、Fork、PR 和 Push。${winner.name} 领先第二名 ${gap}%。切换 Bot 过滤会改变 ${moved} 个项目的排名，箭头表示当前排名相对另一种统计方式的变化。`}
              </p>
            </details>
          </div>
          <div className="deck-area" ref={swipeArea} onTouchCancel={() => { touch.current = null; }} onTouchStart={event => {
            const finger = event.touches[0];
            touch.current = event.touches.length === 1 ? { x: finger.clientX, y: finger.clientY } : null;
          }} onTouchEnd={event => {
            if (!touch.current) return;
            const dx = event.changedTouches[0].clientX - touch.current.x;
            const dy = event.changedTouches[0].clientY - touch.current.y;
            touch.current = null;
            if (Math.abs(dx) > Math.max(42, Math.abs(dy) * 1.6)) choose(index + (dx < 0 ? 1 : -1));
          }}>
            <div className="mobile-score">
              <div>{isEn ? 'Heat' : '综合热度'} <b>{formatted(current.heatScore)}</b><RankMove repo={current} isEn={isEn} /></div>
              <span>
                {current.rank === 1
                  ? (isEn ? `Leads #2 by ${gap}%` : '领先第二名 ' + gap + '%')
                  : (isEn ? `${current.barPct.toFixed(1)}% of #1` : '榜首热度的 ' + current.barPct.toFixed(1) + '%')}
              </span>
            </div>
            <div className="card-pile" data-drawing={drawing || undefined}
              style={{ '--draw-time': cardTiming.draw + 'ms', '--flip-time': cardTiming.flip + 'ms' } as CSSProperties}
              onAnimationEnd={event => { if (event.animationName === 'lift-card') deck.settle(); }}>
              {ranking.map(repo => (
                <ProjectCard key={repo.id} repo={repo} depth={order.indexOf(repo.id)}
                  outgoing={drawing && repo.id === order[1]} visible={deck.entered && !showList} paused={paused} />
              ))}
            </div>
          </div>
          <div className="rank-controller">
            <div className="deck-status" aria-live="polite" aria-atomic="true">
              <span className="sr-only">{isEn ? `${current.name}, rank ${current.rank}.` : `${current.name}，第 ${current.rank} 名。`}</span>
              <b>{padded(index + 1)}</b> / {padded(ranking.length)}
            </div>
            <div className="deal-scale" aria-hidden="true">
              {ranking.map((repo, i) => <i key={repo.id} className={i <= index ? 'progressed' : ''} />)}
            </div>
            <span className="deal-hint">{!deck.manual && <span>{isEn ? 'Scroll to draw · ' : '滚动换牌 · '}</span>}{isEn ? 'Click to flip' : '点击翻面'}</span>
            <button className="pause-print" type="button" aria-pressed={paused}
              title={paused ? (isEn ? 'Resume rotation' : '继续转动') : (isEn ? 'Pause rotation' : '暂停转动')}
              aria-label={paused ? (isEn ? 'Resume rotation' : '继续转动') : (isEn ? 'Pause rotation' : '暂停转动')}
              onClick={() => setPaused(value => !value)}>
              <svg viewBox="0 0 20 20" aria-hidden="true" fill="currentColor">
                <path d={paused ? 'M5 3l12 7-12 7z' : 'M5 4h3v12H5zm7 0h3v12h-3z'} />
              </svg>
            </button>
            <div className="card-arrows">
              {[-1, 1].map(direction =>
                <button type="button" key={direction} onClick={() => choose(index + direction)}
                  aria-label={direction === -1 ? (isEn ? 'Previous card' : '上一张') : (isEn ? 'Next card' : '下一张')}
                  disabled={index + direction < 0 || index + direction >= ranking.length}>
                  <svg viewBox="0 0 24 24" stroke="currentColor" fill="none" strokeWidth="1.8" aria-hidden="true">
                    <path d="M3 12h18m-7-7 7 7-7 7"/>
                  </svg>
                </button>)}
            </div>
          </div>
        </div>
      </div></div>
    </section>
  );
}
