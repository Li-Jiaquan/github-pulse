import { useEffect, useRef, useState } from 'react';
import { closingGlobe, globe, globeMotion } from '../lib/atlas';
import type { PulseDataset } from '../data/pulseData';
import { useLocale } from '../i18n';
import { Arrow } from './HeaderNav';

export function ClosingSection({ dataset }: { dataset: PulseDataset }) {
  const { locale } = useLocale();
  const isEn = locale === 'en';
  const canvas = useRef<HTMLCanvasElement>(null);
  const [paused, setPaused] = useState(false);
  useEffect(() => {
    const art = canvas.current!;
    const footer = art.closest('footer')!;
    const ctx = art.getContext('2d');
    if (!ctx) return;
    const motion = matchMedia('(prefers-reduced-motion: reduce)');
    const world = globeMotion(art, 1.43, schedule);
    let frame = 0, last = 0, clock = 3.6;
    let width = 0, height = 0, visible = false;
    const active = () => !motion.matches && !footer.hasAttribute('data-parked') &&
      !art.hasAttribute('data-paused');

    function render(now: number) {
      frame = 0;
      if (!ctx || !visible || document.hidden || width < 1 || height < 1) return;
      // Keep one landing pose while the pulse becomes coastlines. Begin rotating
      // once the hand-off is complete, and keep the current pose on reverse scroll.
      if (active()) {
        frame = requestAnimationFrame(render);
        if (last && now - last < 31) return;
        const dt = last ? Math.min(.066, (now - last) / 1000) : 0;
        world.advance(dt);
        clock += dt;
        last = now;
      } else {
        last = 0;
      }
      ctx.clearRect(0, 0, width, height);
      const box = closingGlobe(width, height);
      globe(ctx, box, world.angle, clock, 0, { width, height });
    }

    function schedule() {
      if (visible && !document.hidden && !frame) frame = requestAnimationFrame(render);
    }
    const update = () => {
      last = 0;
      if (frame) cancelAnimationFrame(frame);
      frame = 0;
      schedule();
    };
    const observer = new IntersectionObserver(([entry]) => {
      visible = entry.isIntersecting;
      update();
    });
    const resize = new ResizeObserver(([entry]) => {
      width = entry.contentRect.width;
      height = entry.contentRect.height;
      const scale = Math.min(devicePixelRatio, 2);
      art.width = Math.round(width * scale);
      art.height = Math.round(height * scale);
      ctx.setTransform(scale, 0, 0, scale, 0, 0);
      update();
    });
    const state = new MutationObserver(update);
    state.observe(footer, { attributes: true, attributeFilter: ['data-parked'] });
    state.observe(art, { attributes: true, attributeFilter: ['data-paused'] });
    observer.observe(art);
    resize.observe(art);
    motion.addEventListener('change', update);
    document.addEventListener('visibilitychange', update);
    return () => {
      cancelAnimationFrame(frame);
      world.dispose();
      state.disconnect();
      observer.disconnect();
      resize.disconnect();
      motion.removeEventListener('change', update);
      document.removeEventListener('visibilitychange', update);
    };
  }, []);

  return <footer className="closing">
    <div className="wrap">
      <div className="epilogue">
        <div>
          <h2>{isEn ? <>The next pulse,<br/>starts with you</> : <>下一次脉搏，<br/>由你发起</>}<span>.</span></h2>
          <a href="#overview" className="return-home"><i><Arrow up /></i>{isEn ? 'Back to top' : '回到开头'}</a>
        </div>
        <figure className="closing-orbit">
          <canvas ref={canvas} aria-hidden="true" data-paused={paused ? '' : undefined} />
          <button type="button" className="closing-spin" aria-pressed={paused}
            title={paused ? (isEn ? 'Resume globe rotation' : '继续地球自转') : (isEn ? 'Pause globe rotation' : '暂停地球自转')}
            aria-label={paused ? (isEn ? 'Resume globe rotation' : '继续地球自转') : (isEn ? 'Pause globe rotation' : '暂停地球自转')}
            onClick={() => setPaused(value => !value)}>
            <svg viewBox="0 0 16 16" aria-hidden="true"><path d={paused ? 'M4 2l10 6-10 6z' : 'M3 2h3v12H3zM10 2h3v12h-3z'} /></svg>
          </button>
        </figure>
      </div>
      <div className="credits">
        <b>GitHub Pulse<span>.</span></b>
        <span>
          {dataset.sourceMode === 'live'
            ? `${isEn ? 'Live Pipeline' : '实时链路'} · ${dataset.pipelineSummary || 'Flink + Spark + MySQL'}`
            : (isEn ? 'Demo Mode · Arcs are illustrative' : '演示数据模式 · 地球连线为示意图')}
        </span>
        <span>{isEn ? 'Map data: Natural Earth' : '底图来自 Natural Earth'}</span>
      </div>
    </div>
  </footer>;
}
