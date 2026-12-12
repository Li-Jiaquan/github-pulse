import { useLayoutEffect, useRef, useState } from 'react';
import type { PulseDataset } from '../data/pulseData';
import { useLocale } from '../i18n';
import { OdometerNumber, RollingNumber } from './AnimatedNumber';
import { Arrow } from './HeaderNav';
import { mountAtlas, ramp } from '../lib/atlas';
import { beats as stops, motionQuery } from '../lib/storyPlayback';

const number = (value: number) => value.toLocaleString('en-US');

export function HeroSection({
  dataset,
  toggle,
  onRetry,
}: {
  dataset: PulseDataset;
  toggle: () => void;
  onRetry?: () => void;
}) {
  const { locale } = useLocale();
  const isEn = locale === 'en';
  const scenes = isEn ? ['Ingestion', 'Bot Gate', 'Categories'] : ['事件涌入', '识别 Bot', '事件分类'];
  const { overview: o, meta, botFiltered } = dataset;
  const track = useRef<HTMLElement>(null);
  const stage = useRef<HTMLDivElement>(null);
  const canvas = useRef<HTMLCanvasElement>(null);
  const [scene, setScene] = useState(-1);
  const [manual, setManual] = useState(0);
  const [paused, setPaused] = useState(false);
  const [selected, setSelected] = useState(0);
  const [simple, setSimple] = useState(() => !window.matchMedia(motionQuery).matches);
  const atlas = useRef<ReturnType<typeof mountAtlas> | null>(null);
  const category = dataset.categories[selected] ?? dataset.categories[0];
  const sourceLabel =
    dataset.sourceMode === 'live'
      ? (dataset.pipelineSummary ? `${isEn ? 'Live' : '实时数据'} · ${dataset.pipelineSummary}` : (isEn ? 'Live' : '实时数据'))
      : dataset.sourceMode === 'demo'
        ? (isEn ? 'Demo Data' : '演示数据')
        : (isEn ? 'Offline Demo' : '离线演示回退');

  useLayoutEffect(() => {
    const mq = matchMedia(motionQuery);
    const update = () => setSimple(!mq.matches);
    mq.addEventListener('change', update);
    return () => mq.removeEventListener('change', update);
  }, []);

  useLayoutEffect(() => {
    const el = track.current!;
    const pin = stage.current!;
    const art = mountAtlas(canvas.current!, simple);
    atlas.current = art;
    let frame = 0;
    const update = () => {
      frame = 0;
      if (simple) {
        setScene(-1);
        pin.removeAttribute('style');
        return;
      }
      const distance = el.offsetHeight - pin.offsetHeight;
      const start = parseFloat(getComputedStyle(pin).top) - el.getBoundingClientRect().top;
      const progress = Math.max(0, Math.min(1, start / Math.max(1, distance)));
      const opening = ramp(progress, 0.015, 0.19);
      pin.style.setProperty('--zoom', String(opening));
      pin.style.setProperty('--fade', String(1 - ramp(progress, 0, 0.12)));
      pin.style.setProperty('--reveal', String(ramp(progress, 0.125, 0.205)));
      pin.style.setProperty('--progress', String(progress));
      // Fade only between beats. Reversing scroll retraces the same transition.
      const distanceToCut = Math.min(Math.abs(progress - 0.44), Math.abs(progress - 0.74));
      pin.style.setProperty('--caption', String(ramp(distanceToCut, 0, .062)));
      setScene(progress < 0.14 ? -1 : progress < 0.44 ? 0 : progress < 0.74 ? 1 : 2);
      art.seek(progress);
    };
    const schedule = () => { if (!frame) frame = requestAnimationFrame(update); };
    const observer = new ResizeObserver(schedule);
    observer.observe(pin);
    window.addEventListener('scroll', schedule, { passive: true });
    window.addEventListener('resize', schedule);
    update();
    return () => {
      cancelAnimationFrame(frame);
      observer.disconnect();
      window.removeEventListener('scroll', schedule);
      window.removeEventListener('resize', schedule);
      art.destroy();
    };
  }, [simple]);

  useLayoutEffect(() => {
    atlas.current?.configure(botFiltered, paused, dataset.categories.map(item => item.pct), simple ? stops[manual] : undefined, selected);
  }, [botFiltered, paused, dataset, simple, manual, selected]);

  function go(index: number) {
    if (simple) {
      setManual(index);
      document.getElementById('flow')?.scrollIntoView();
      return;
    }
    track.current!.dispatchEvent(new CustomEvent('pulse:beat', { detail: index }));
  }

  const beat = simple ? manual : Math.max(0, scene);
  const raw = o.humanEvents + o.botEvents;
  const steps = isEn
    ? [
        {
          title: 'One collaboration, one signal.',
          value: number(raw),
          label: 'raw events',
          text: 'Every star, push, and pull request leaves a record in Kafka. Orange particles mark automated bot traffic.',
        },
        {
          title: botFiltered ? 'Which events come from bots?' : 'Including automated activity.',
          value: o.botPct + '%',
          label: botFiltered ? 'bot traffic isolated' : 'bot traffic included',
          text: `Flink routes by actor signature: ${number(o.humanEvents)} human events and ${number(o.botEvents)} automated events.`,
        },
        {
          title: 'Five actions, one heat score.',
          value: number(o.totalEvents),
          label: 'events counted',
          text: 'Five event categories contribute weighted heat to each repository. Pick a branch to inspect.',
        },
      ]
    : [
        { title: '一次协作，一条信号。', value: number(raw), label: '条原始事件',
          text: '给项目点星、推送代码、提交合并请求，都会在 Kafka 中留下一条记录。橙色粒子代表自动化活动。' },
        { title: botFiltered ? '哪些事件来自机器人？' : '将自动化活动放回榜单。',
          value: o.botPct + '%', label: botFiltered ? '自动化事件已分离' : '自动化事件已计入',
          text: 'Flink 按账号特征分流。' + number(o.humanEvents) + ' 条来自开发者，另有 ' + number(o.botEvents) + ' 条来自自动化账号。' },
        { title: '五种行为，汇成热度。', value: number(o.totalEvents), label: '条事件参与统计',
          text: '五类事件以不同权重计入项目热度。选择分支，查看活动明细。' },
      ];
  const step = steps[beat];
  return <section id="overview" ref={track} className={simple ? 'journey simple' : 'journey'}>
    <div className="pin-space"><div className="stage" ref={stage}>
      <canvas className="atlas" ref={canvas} aria-hidden="true" />
      <div className="cover wrap" ref={node => { if (node) node.inert = scene >= 0; }}>
        <div className="dateline mono">
          <span><i /> {isEn ? 'Global Open-Source Atlas' : '全球开源活动图谱'}</span>
          <span role="status" aria-live="polite">
            {meta.dateTag} &nbsp; / &nbsp; UTC+8 &nbsp; · &nbsp; {sourceLabel}
            {dataset.sourceMode === 'fallback' && onRetry && (
              <>
                {' '}
                <button
                  type="button"
                  onClick={onRetry}
                  style={{ textDecoration: 'underline', cursor: 'pointer', marginLeft: '6px' }}
                >
                  {isEn ? 'Retry' : '重试连接'}
                </button>
              </>
            )}
          </span>
        </div>
        <div className="cover-body">
          <div className="intro">
            <h1>GitHub<br/><span className="space"> </span>Pulse<span>.</span></h1>
            <p>{botFiltered ? (isEn ? 'Developers worldwide left' : '全球开发者留下了') : (isEn ? 'Developers & bots left' : '开发者与 Bot 共留下了')}</p>
            <div className={'counter ' + (o.totalEvents >= 100000000 ? 'long' : '')}>
              <OdometerNumber value={o.totalEvents} variant="hero" /> <b>{isEn ? 'pulses' : '次脉搏'}</b>
            </div>
          </div>
          <div className="atlas-window" data-globe>
            <span className="registration" aria-hidden="true" />
            <div className="globe-controls">
              <button type="button" aria-label={paused ? (isEn ? 'Resume motion' : '继续动画') : (isEn ? 'Pause motion' : '暂停动画')} aria-pressed={paused} onClick={() => setPaused(v => !v)}>
                <svg viewBox="0 0 16 16"><path d={paused ? 'M4 2l10 6-10 6z' : 'M3 2h3v12H3zM10 2h3v12h-3z'} /></svg>
              </button>
              <span>{isEn ? 'Drag to rotate' : '拖动旋转地球'}</span>
            </div>
          </div>
        </div>
        <div className="cover-foot">
          <a className="dive" href="#flow"><i><Arrow /></i><span>{isEn ? 'Scroll to explore' : '滚动探索'}<small>SCROLL TO EXPLORE</small></span></a>
          <div className="measure"><span>{isEn ? 'Platform Heat' : '全站热度'}</span><strong><RollingNumber value={o.totalHeatScore} /></strong>{o.heatDeltaPct != null && <em>{o.heatDeltaPct >= 0 ? '+' : ''}{o.heatDeltaPct}%</em>}</div>
          <div className="measure"><span>{isEn ? 'Active Repos' : '活跃仓库'}</span><strong><RollingNumber value={o.activeRepos} /></strong>{o.activeRepoDeltaPct != null && <em>{o.activeRepoDeltaPct >= 0 ? '+' : ''}{o.activeRepoDeltaPct}%</em>}</div>
          <div className="measure"><span>{isEn ? 'Star / Fork' : 'Star / Fork 互动'}</span><strong><RollingNumber value={o.starForkTotal} /></strong></div>
        </div>
      </div>
      <div className="flow-content" id={simple ? 'flow' : undefined} ref={node => { if (node) node.inert = !simple && scene < 0; }}>
        <div className="wrap flow-inner">
          <div className="flow-meta"><span>{isEn ? 'EVENT FLOW' : '事件流'} &nbsp; / &nbsp; 0{beat + 1} — 03</span>
            <button type="button" onClick={() => setPaused(v => !v)}>{paused ? (isEn ? 'Resume' : '继续动画') : (isEn ? 'Pause' : '暂停动画')}</button>
          </div>
          <div className="flow-body">
            <div className="flow-caption" key={beat} aria-live="polite">
              <h2>{step.title}</h2>
              <div className="flow-value">{step.value} <span>{step.label}</span></div>
              <p>{step.text}</p>
              {beat === 1 && <button type="button" className="toggle-bot" onClick={toggle}>{botFiltered ? (isEn ? 'Include Bot Events' : '计入 Bot 事件') : (isEn ? 'Filter Bot Events' : '过滤 Bot 事件')}</button>}
            </div>
            <div className="diagram" data-diagram>
              {beat === 2 && <div className="branch-list">
                {dataset.categories.map((c, i) => <button type="button" key={c.id} aria-pressed={i === selected}
                  onClick={() => setSelected(i)}><i style={{ background: c.color }} />{c.name} <b>{c.pct}%</b></button>)}
              </div>}
              {beat === 2 && <span className="detail" aria-live="polite">{category.sublabel} · {number(category.count)}{isEn ? ' events' : ' 次'}</span>}
              {beat === 1 && <span className="gate-label">{botFiltered ? (isEn ? 'Bots isolated' : 'Bot 已分离') : (isEn ? 'All passed' : '全部通过')}</span>}
            </div>
          </div>
          <div className="flow-bottom">
            <div className="time-line"><i style={simple ? { transform: 'scaleX(' + (beat + 1) / 3 + ')' } : undefined} /></div>
            <div className="cues">{scenes.map((name, index) =>
              <button type="button" key={name} onClick={() => go(index)} aria-pressed={beat === index}><span>0{index + 1}</span>{name}</button>)}
              <a href="#ranking" aria-label={isEn ? 'Jump to Leaderboard' : '跳至热榜'} className="onward">{isEn ? 'Leaderboard' : '跳至热榜'} <Arrow /></a>
            </div>
          </div>
        </div>
      </div>
    </div></div>
    {!simple && <div className="flow-anchor" id="flow" />}
  </section>;
}
