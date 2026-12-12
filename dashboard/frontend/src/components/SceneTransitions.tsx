import { useLayoutEffect, useRef } from 'react';
import { ramp } from '../lib/atlas';
import { motionQuery, mountPlayback } from '../lib/storyPlayback';
import { drawScene, iris, measureScene, type Cut, type Scene } from '../lib/choreography';

interface Passage {
  cut: Cut;
  trigger: HTMLElement;
  before: HTMLElement;
  after: HTMLElement;
}

const select = (selector: string) => document.querySelector<HTMLElement>(selector)!;

function passage(cut: Cut, trigger: string, before: string, after: string): Passage {
  return { cut, trigger: select(trigger), before: select(before), after: select(after) };
}
function fade(frame: HTMLElement, words: number, shape: number, detail = words) {
  const { style } = frame;
  style.setProperty('--words', String(words));
  style.setProperty('--shape', String(shape));
  style.setProperty('--detail-in', String(detail));
}

// Do not propagate per-frame CSS variables into the ten complete front/back subtrees.
// Only the outer pile and the four blocks next to it change during a hand-off.
function rankStyles(rank: HTMLElement) {
  const title = rank.querySelector<HTMLElement>('.rank-heading')!;
  const labels = rank.querySelectorAll<HTMLElement>('.rank-controller,.rank-index,.mobile-score');
  const pile = rank.querySelector<HTMLElement>('.card-pile')!;
  const fade = (words: number, shape: number, detail: number, fold = 0) => {
    title.style.opacity = String(words);
    title.style.translate = (words - 1) * 5 + 'vw 0';
    for (const label of labels) {
      label.style.opacity = String(detail);
      if (!label.classList.contains('rank-index')) label.style.translate = '0 ' + (1 - detail) * 28 + 'px';
    }
    pile.style.opacity = String(shape);
    pile.style.transform = fold ? 'translate(' + (-4 * fold) + 'vw,' + (3 * fold) + 'svh) rotate(' +
      (-9 * fold) + 'deg) scale(' + (1 - .22 * fold) + ')' : '';
    const art = rank.querySelector<HTMLElement>('.dealt .project-print')!;
    const plot = rank.querySelector<HTMLElement>('.dealt .momentum-plot')!;
    art.style.opacity = plot.style.opacity = fold ? String(detail) : '';
  };
  const restore = () => {
    for (const el of [title, ...labels, pile, ...rank.querySelectorAll<HTMLElement>('.project-print,.momentum-plot')]) {
      for (const property of ['opacity', 'translate', 'transform']) el.style.removeProperty(property);
    }
  };
  return { fade, restore };
}

function reset({ before, after }: Passage) {
  for (const frame of [before, after]) {
    delete frame.dataset.depart;
    delete frame.dataset.arrive;
    frame.inert = false;
    frame.removeAttribute('data-parked');
    for (const prop of ['clip-path', '--words', '--shape', '--detail-in']) {
      frame.style.removeProperty(prop);
    }
  }
}

function compose({ before, after, cut }: Passage, scene: Scene, p: number, rank: ReturnType<typeof rankStyles>) {
  const { w, h } = scene;
  // Native sticky positioning keeps both frames in register with the fixed canvas.
  if (before.inert !== (p > .12)) before.inert = p > .12;
  if (after.inert !== (p < .88)) after.inert = p < .88;
  const out = (start: number, end: number) => 1 - ramp(p, start, end);
  const into = (start: number, end: number) => ramp(p, start, end);
  if (cut === 'collect') {
    const card = scene.card!;
    const t = into(.075, .77);
    const inset = [card.y, w - card.x - card.w, h - card.y - card.h, card.x].map(x => x * t + 'px');
    before.style.clipPath = 'inset(' + inset.join(' ') + ' round ' + Math.min(21, card.w * .04) * t + 'px)';
    fade(before, out(.025, .24), out(.045, .32), out(.67, .93));
    rank.fade(into(.34, .73), into(.50, .90), into(.55, .89));
    before.toggleAttribute('data-parked', p > .45);
    after.toggleAttribute('data-parked', p < .55);
  } else if (cut === 'unwind') {
    rank.fade(out(.02, .32), out(.11, .437), out(.03, .23), into(.05, .52));
    before.toggleAttribute('data-parked', p > .34);
    fade(after, into(.52, .85), into(.778, .974), into(.726, .959));
  } else if (cut === 'weave') {
    const [x, y] = scene.origin;
    after.style.clipPath = 'circle(' + iris(scene, p) + 'px at ' + x + 'px ' + y + 'px)';
    fade(before, out(.02, .36), out(.045, .27));
    fade(after, into(.60, .877), into(.727, .976), into(.68, .95));
  } else {
    // An expanding horizon replaces the dark chart with the opening paper stock.
    const r = into(.08, .84);
    after.toggleAttribute('data-parked', p < .986);
    after.style.clipPath = 'ellipse(' + w * 1.32 * r + 'px ' + h * 1.39 * r + 'px at 68% 106%)';
    fade(before, out(.02, .32), out(.04, .28));
    fade(after, into(.59, .91), into(.71, .98), into(.7, .98));
  }
}

export function SceneTransitions() {
  const canvas = useRef<HTMLCanvasElement>(null);
  useLayoutEffect(() => {
    const output = canvas.current!;
    const ctx = output.getContext('2d');
    if (!ctx) return;
    const root = document.documentElement;
    const media = matchMedia(motionQuery);
    const header = select('header');
    const scenes = [
      passage('collect', '#ranking', '.journey .stage', '.rank-stage'),
      passage('unwind', '#ecosystem', '.rank-stage', '.ecosystem-page'),
      passage('weave', '#trend', '.ecosystem-page', '.trend'),
      passage('home', '#ending', '.trend', '.closing'),
    ];
    const rank = rankStyles(select('.rank-stage'));
    const anchors = [select('#overview'), ...scenes.map(item => item.trigger)];
    const chapters = anchors.filter(anchor => anchor.classList.contains('chapter'));
    const sizeChapters = () => {
      const heights = chapters.map(el => el.getBoundingClientRect().height);
      chapters.forEach((el, i) => el.style.setProperty('--chapter-height', heights[i] + 'px'));
    };
    let dirty = true;
    let current: Passage | undefined;
    let sample: Scene | undefined;
    let raf = 0, last = 0, p = 0, update = true;
    let warmup = 0;
    const clear = () => {
      if (current) {
        reset(current);
        if (current.cut === 'collect' || current.cut === 'unwind') rank.restore();
      }
      current = undefined;
      sample = undefined;
      delete output.dataset.cut;
    };

    const run = (now: number) => {
      raf = 0;
      if (!media.matches || document.hidden) return;
      if (update || warmup > 0) {
        update = false;
        const mast = header.offsetHeight;
        const h = output.clientHeight;
        const w = output.clientWidth;
        let next: Passage | undefined;
        let active = 0;
        for (const item of scenes) {
          const offset = item.trigger.getBoundingClientRect().top - mast;
          if (offset <= 1) { active++; continue; }
          if (offset < h - 1) {
            next = item;
            p = 1 - offset / h;
          }
          break;
        }
        anchors.forEach((el, i) => el.toggleAttribute('data-onstage',
          i === active || (!!next && i === active + 1)));
        if (next !== current) {
          clear();
          if (next) {
            next.before.dataset.depart = next.cut;
            next.after.dataset.arrive = next.cut;
            output.dataset.cut = next.cut;
            current = next;
            warmup = 3;
          }
        }
        if (!current) return;
        const dpr = Math.min(1.65, devicePixelRatio);
        if (output.width !== Math.round(w * dpr) || output.height !== Math.round(h * dpr)) {
          output.width = Math.round(w * dpr);
          output.height = Math.round(h * dpr);
          ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
        }
        const { cut, before, after } = current;
        // Canvas traces update their typed buffers in place; layout and chart geometry
        // are stable until the content or viewport changes.
        if (dirty || warmup || !sample || sample.from.dots.count < 2 || sample.to.dots.count < 2) {
          sample = measureScene(cut, before, after, w, h);
          dirty = false;
        }
        compose(current, sample, p, rank);
        if (warmup > 0) warmup--;
        last = 0;
      }
      if (!current || !sample) return;
      if (now - last > 30) {
        drawScene(ctx, sample, p);
        last = now;
      }
      const live = (current.cut === 'collect' && (p < .45 || p > .55)) ||
        (current.cut === 'unwind' && p < .34);
      if (warmup > 0 || live) raf = requestAnimationFrame(run);
    };
    const schedule = () => {
      update = true;
      if (media.matches && !raf && !document.hidden) raf = requestAnimationFrame(run);
    };
    const invalidate = () => { dirty = true; schedule(); };
    let stopPlayback: (() => void) | undefined;
    const configure = () => {
      stopPlayback?.();
      cancelAnimationFrame(raf);
      raf = 0;
      clear();
      root.classList.toggle('story-motion', media.matches);
      if (media.matches) {
        sizeChapters();
        stopPlayback = mountPlayback(anchors, header, output);
        update = true;
        run(performance.now());
      } else {
        anchors.forEach(el => el.removeAttribute('data-onstage'));
        chapters.forEach(el => el.style.removeProperty('--chapter-height'));
      }
    };
    const observer = new ResizeObserver(entries => {
      if (media.matches && entries.some(entry => chapters.includes(entry.target as HTMLElement))) sizeChapters();
      invalidate();
    });
    for (const target of [document.body, output, ...scenes.map(item => item.trigger)]) observer.observe(target);
    const values = new MutationObserver(invalidate);
    values.observe(select('.ecosystem-page'), {
      attributes: true, childList: true, subtree: true, attributeFilter: ['data-angle', 'data-line', 'data-selected'],
    });
    for (const item of [select('.history-plot'), select('.rank-stage')]) {
      values.observe(item, { attributes: true, subtree: true, attributeFilter: ['data-volume', 'data-depth', 'data-line', 'class'] });
    }
    media.addEventListener('change', configure);
    document.addEventListener('visibilitychange', schedule);
    window.addEventListener('scroll', schedule, { passive: true });
    window.addEventListener('resize', invalidate);
    configure();
    return () => {
      stopPlayback?.();
      cancelAnimationFrame(raf);
      observer.disconnect();
      values.disconnect();
      media.removeEventListener('change', configure);
      document.removeEventListener('visibilitychange', schedule);
      window.removeEventListener('scroll', schedule);
      window.removeEventListener('resize', invalidate);
      clear();
      anchors.forEach(el => el.removeAttribute('data-onstage'));
      chapters.forEach(el => el.style.removeProperty('--chapter-height'));
      root.classList.remove('story-motion');
    };
  }, []);
  return <canvas className="scene-ink" ref={canvas} aria-hidden="true" />;
}
