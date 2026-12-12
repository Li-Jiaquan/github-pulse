import { memo, useLayoutEffect, useRef } from 'react';
import { makeRenderer, type Sculpture, type Pigment } from '../lib/sculpture';

interface Print extends Sculpture {
  paper: Pigment;
}

// The geometry belongs to the repository, so its print travels with it when the ranks change.
const prints: Record<string, Print> = {
  'deepseek-r1': { paper: 'ink', loops: 2, twist: 3, turns: 1, tilt: -0.36, thickness: 0.34 },
  'apache-flink': { paper: 'orange', loops: 3, twist: 2, turns: 1, tilt: 0.3, thickness: 0.26 },
  'astral-uv': { paper: 'paper', loops: 5, twist: 1, turns: 1, tilt: -0.2, thickness: 0.29 },
  'vercel-nextjs': { paper: 'ink', loops: 3, twist: 4, turns: 2, tilt: 0.12, thickness: 0.2 },
  ollama: { paper: 'paper', loops: 2, twist: 5, turns: 2, tilt: -0.55, thickness: 0.24 },
  'rust-lang': { paper: 'orange', loops: 7, twist: 2, turns: 1, tilt: 0.05, thickness: 0.32 },
  langgraph: { paper: 'ink', loops: 3, twist: 2, turns: 2, tilt: 0.55, thickness: 0.29 },
  vllm: { paper: 'orange', loops: 4, twist: 3, turns: 1, tilt: -0.52, thickness: 0.31 },
  'zed-editor': { paper: 'paper', loops: 6, twist: 1, turns: 1, tilt: 0.35, thickness: 0.27 },
  'mcp-servers': { paper: 'ink', loops: 5, twist: 2, turns: 2, tilt: -0.24, thickness: 0.2 },
};

const PAPERS: Pigment[] = ['ink', 'orange', 'paper'];

function hashId(id: string): number {
  let h = 2166136261;
  for (let i = 0; i < id.length; i++) {
    h ^= id.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}

export const printFor = (id: string): Print => {
  if (prints[id]) return prints[id];
  const h = hashId(id);
  return {
    paper: PAPERS[h % PAPERS.length],
    loops: 2 + ((h >>> 3) % 6),
    twist: 1 + ((h >>> 7) % 5),
    turns: 1 + ((h >>> 11) % 2),
    tilt: Number((((((h >>> 13) % 111) - 55) / 100)).toFixed(2)),
    thickness: Number((0.2 + (((h >>> 20) % 15) / 100)).toFixed(2)),
  };
};

const artWidth = 852;
const artHeight = 436;
let draw: ReturnType<typeof makeRenderer> | undefined;

interface PrintProps {
  id: string;
  foreground: boolean;
  visible: boolean;
  animate: boolean;
}

export const ProjectPrint = memo(function ProjectPrint({ id, foreground, visible, animate }: PrintProps) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const clock = useRef(0);
  const painted = useRef(false);

  useLayoutEffect(() => {
    if (!visible) return;
    const surface = canvas.current!;
    const card = surface.closest('article')!;
    const paint = () => {
      const ctx = surface.getContext('2d');
      if (!ctx) return;
      draw ??= makeRenderer(artWidth, artHeight);
      draw(ctx, printFor(id), clock.current);
      painted.current = true;
    };
    if (!foreground) {
      // Fill the buried cards between frames. Switching to one cancels its idle job.
      if (painted.current) return;
      if (typeof window.requestIdleCallback === 'function') {
        const task = window.requestIdleCallback(paint);
        return () => window.cancelIdleCallback(task);
      }
      const task = window.setTimeout(paint, 100 + Number(card.dataset.depth) * 70);
      return () => clearTimeout(task);
    }
    if (!painted.current) paint();
    if (!animate) return;
    const stage = card.closest<HTMLElement>('.rank-stage')!;
    const motion = matchMedia('(prefers-reduced-motion: reduce)');
    const coarsePointer = matchMedia('(pointer: coarse)');
    let raf = 0, last = 0, cost = 0;
    const tick = (now: number) => {
      raf = requestAnimationFrame(tick);
      // Keep interactive motion smooth on fast devices, with a lower mobile/render-cost budget.
      const budget = coarsePointer.matches || cost > 7 ? 32 : 15.6;
      if (now - last < budget) return;
      const dt = Math.min(.066, (now - last) / 1000);
      last = now;
      clock.current += dt;
      const before = performance.now();
      paint();
      cost += (performance.now() - before - cost) * .1;
    };
    const update = () => {
      cancelAnimationFrame(raf);
      if (!document.hidden && !motion.matches && !stage.hasAttribute('data-parked')) {
        last = performance.now();
        raf = requestAnimationFrame(tick);
      }
    };
    const visibility = new MutationObserver(update);
    visibility.observe(stage, { attributes: true, attributeFilter: ['data-parked'] });
    document.addEventListener('visibilitychange', update);
    motion.addEventListener('change', update);
    update();
    return () => {
      cancelAnimationFrame(raf);
      visibility.disconnect();
      document.removeEventListener('visibilitychange', update);
      motion.removeEventListener('change', update);
    };
  }, [id, foreground, animate, visible]);

  return <canvas className="project-print" ref={canvas} width={artWidth} height={artHeight} aria-hidden="true" />;
});
