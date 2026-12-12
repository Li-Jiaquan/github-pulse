import { useEffect, useRef } from 'react';

interface Signal {
  volume: number;
  level: number;
}

const { floor, min, max, round, PI } = Math;
const cycle = 4.32;
const amber = '#ff6937';
const segment = (t: number, at: number, width: number) => max(0, 1 - Math.abs((t - at) / width));

// The baseline and all plotted values stay untouched. This companion trace is drawn
// in screen coordinates so the short, sharp beat keeps its proportions on a phone.
function draw(ctx: CanvasRenderingContext2D, columns: Signal[], active: number, seconds: number,
  width: number, height: number, pad: number, small: boolean, step: number, barWidth: number) {
  ctx.clearRect(-pad, -36, width + 2 * pad, height + 72);
  const period = width / 4;
  const division = width / columns.length;
  const lead = (seconds / cycle % 1) * width;
  const trail = period * 1.23;
  const position = (x: number) => {
    const f = min(columns.length - 1, max(0, x / division - .5));
    const k = floor(f);
    const y = height * (columns[k].level + (columns[min(k + 1, columns.length - 1)].level - columns[k].level) * (f - k));
    const v = x / period % 1;
    const beat = .14 * segment(v, .327, .06) - .18 * segment(v, .435, .031) +
      segment(v, .47, .022) - .39 * segment(v, .505, .024) + .216 * segment(v, .643, .084);
    const scale = min(small ? 27 : 54, height * .184, y + 9, (height - y + 6) * 2.45);
    return y - scale * beat;
  };

  // Each illuminated band stays inside the corresponding column's measured height.
  const half = max(0, floor((barWidth / step - 1) / 2));
  for (let i = 0; i < columns.length; i++) {
    const x = (i + .5) * division;
    const delay = (lead - x + width) % width / width * cycle;
    if (delay > .79) continue;
    const rows = max(1, floor(columns[i].volume * height / step + .5));
    const hot = i === active;
    const center = (delay / .79) * (rows + 7) - 3;
    const extent = min(8, max(3, .26 * rows));
    ctx.fillStyle = hot ? '#ffe5b1' : '#ff8052';
    for (let row = max(0, floor(center - extent)); row < min(rows, center + extent); row++) {
      ctx.globalAlpha = (hot ? .96 : .83) * segment(row, center, extent) * min(1, (.79 - delay) * 10);
      ctx.beginPath();
      for (let col = -half; col <= half; col++) {
        const xx = x + col * step, y = height - step * (row + .5);
        const r = step * .368;
        ctx.moveTo(xx + r, y);
        ctx.arc(xx, y, r, 0, PI * 2);
      }
      ctx.fill();
    }
    const age = min(1, delay / .6);
    ctx.globalAlpha = (1 - age) ** 2;
    ctx.lineWidth = small ? 1 : 1.5;
    ctx.strokeStyle = amber;
    ctx.beginPath();
    ctx.arc(x, columns[i].level * height, (small ? 4 : 6) + age * (small ? 10 : 19), 0, PI * 2);
    ctx.stroke();
  }

  // Let the previous beat decay on the right while the next enters from the left.
  ctx.lineJoin = ctx.lineCap = 'round';
  for (const head of [lead, lead + width]) {
    const from = max(0, head - trail);
    const end = min(width, head);
    if (from >= end) continue;
    const path = new Path2D();
    const sample = small ? .4 : .86;
    path.moveTo(from, position(from));
    for (let x = from + sample; x < end; x += sample) path.lineTo(x, position(x));
    path.lineTo(end, position(end));
    const gradient = ctx.createLinearGradient(head - trail, 0, head, 0);
    gradient.addColorStop(0, 'rgba(241,75,29,0)');
    gradient.addColorStop(.26, 'rgba(249,88,40,.64)');
    gradient.addColorStop(.71, '#ff6832');
    gradient.addColorStop(.986, '#ff8754');
    gradient.addColorStop(1, '#fff2d5');
    ctx.strokeStyle = gradient;
    ctx.globalAlpha = .16;
    ctx.lineWidth = small ? 4.5 : 8;
    ctx.stroke(path);
    ctx.globalAlpha = 1;
    ctx.lineWidth = small ? 1.85 : 2.7;
    ctx.stroke(path);
  }
  const tip = position(lead);
  const fade = min(1, lead / 15, (width - lead) / 15);
  for (const [r, color, alpha] of [[14, amber, .12], [7.5, amber, .34], [4.4, amber, 1], [2.25, '#fff8e8', 1]] as const) {
    ctx.globalAlpha = fade * alpha;
    ctx.fillStyle = color;
    ctx.beginPath();
    ctx.arc(lead, tip, r * (small ? .67 : 1), 0, PI * 2);
    ctx.fill();
  }
  ctx.globalAlpha = 1;
}

export function PulseTrace() {
  const canvas = useRef<HTMLCanvasElement>(null);
  useEffect(() => {
    const layer = canvas.current!;
    const plot = layer.parentElement!;
    const page = plot.closest('section')!;
    const brush = layer.getContext('2d');
    if (!brush) return;
    const media = matchMedia('(prefers-reduced-motion: reduce)');
    let frame = 0, previous = 0, seconds = .52;
    let visible = false;
    let columns: Signal[] = [];
    let width = 0, height = 0, step = 6, barWidth = 0, small = false;
    const pad = 14;

    const render = (now: number) => {
      frame = requestAnimationFrame(render);
      if (previous && now - previous < 16) return;
      seconds += previous ? min(.066, (now - previous) / 1000) : 0;
      previous = now;
      draw(brush, columns, Number(plot.getAttribute('aria-valuenow')), seconds, width, height, pad, small, step, barWidth);
    };
    const refresh = () => {
      const enabled = visible && width > 0 && height > 0 && !document.hidden && !page.inert &&
        !media.matches && !plot.hasAttribute('data-paused');
      plot.toggleAttribute('data-live', enabled);
      if (frame) cancelAnimationFrame(frame);
      previous = frame = 0;
      if (enabled) frame = requestAnimationFrame(render);
    };
    const measure = () => {
      width = plot.clientWidth;
      height = plot.clientHeight;
      const dpr = min(2, devicePixelRatio);
      layer.width = round((width + 2 * pad) * dpr);
      layer.height = round((height + 72) * dpr);
      brush.setTransform(dpr, 0, 0, dpr, pad * dpr, 36 * dpr);
      const dots = plot.querySelector<HTMLElement>('.bucket i')!;
      step = parseFloat(getComputedStyle(dots).backgroundSize);
      barWidth = dots.getBoundingClientRect().width;
      small = width < 540;
      columns = Array.from(plot.querySelectorAll<HTMLElement>('.bucket'), bucket => ({
        volume: Number(bucket.dataset.volume), level: Number(bucket.dataset.level),
      }));
      refresh();
    };
    const resize = new ResizeObserver(measure);
    const numbers = new MutationObserver(measure);
    const state = new MutationObserver(refresh);
    const inView = new IntersectionObserver(([entry]) => {
      visible = entry.isIntersecting;
      refresh();
    });
    resize.observe(plot);
    numbers.observe(plot, { attributes: true, subtree: true, attributeFilter: ['data-volume', 'data-level'] });
    state.observe(page, { attributes: true, attributeFilter: ['inert'] });
    state.observe(plot, { attributes: true, attributeFilter: ['data-paused'] });
    inView.observe(plot);
    document.addEventListener('visibilitychange', refresh);
    media.addEventListener('change', refresh);
    return () => {
      cancelAnimationFrame(frame);
      plot.removeAttribute('data-live');
      resize.disconnect();
      numbers.disconnect();
      state.disconnect();
      inView.disconnect();
      document.removeEventListener('visibilitychange', refresh);
      media.removeEventListener('change', refresh);
    };
  }, []);
  return <canvas className="pulse-trace" aria-hidden="true" ref={canvas} />;
}
