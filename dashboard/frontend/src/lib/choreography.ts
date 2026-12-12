import { closingGlobe, ramp } from './atlas';
import { PrintTrace, readTrace } from './printTrace';

export type Cut = 'collect' | 'unwind' | 'weave' | 'home';
export interface Box { x: number; y: number; w: number; h: number }
interface Track { sweep: number; radius: number; picked: boolean }
interface Field { box: Box; dots: PrintTrace; tracks?: Track[]; accent?: number }
export interface Scene {
  mode: Cut;
  w: number;
  h: number;
  from: Field;
  to: Field;
  card?: Box;
  origin: [number, number];
}

const tau = Math.PI * 2;
const { cos, sin, min, max } = Math;
export const mix = (a: number, b: number, t: number) => a + (b - a) * t;
const fraction = (n: number) => n - Math.floor(n);

function boxOf(node: Element, frame: HTMLElement, alignBottom: boolean, h: number): Box {
  const r = node.getBoundingClientRect(), parent = frame.getBoundingClientRect();
  return { x: r.left, y: r.top - parent.top + (alignBottom ? h - parent.height : 0), w: r.width, h: r.height };
}

const resolution = (w: number) => w < 600 ? 186 : 348;
const radians = Math.PI / 180;

// Keep the six languages in separate lanes even when a short arc has fewer dots.
function trackField(orbit: HTMLElement, box: Box, w: number, origin: [number, number]): Field {
  // A temporary hover ends when the outgoing page becomes inert. Keep the
  // iris anchored to the actual filter throughout the forward and reverse pass.
  const selection = orbit.querySelector('.language-track[data-selected]') ?? orbit.querySelector('.language-track');
  const tracks = Array.from(orbit.querySelectorAll<SVGGElement>('.language-track'), arc => ({
    sweep: Number(arc.dataset.angle) * radians,
    radius: Number(arc.dataset.radius),
    picked: arc === selection,
  }));
  const samples = resolution(w);
  const dots = new PrintTrace(tracks.length * samples);
  let accent = 0;
  for (const [i, track] of tracks.entries()) {
    if (!track.picked) continue;
    const end = 105 * radians + track.sweep;
    origin[0] = box.x + box.w * (.5 + track.radius * cos(end) / 480);
    origin[1] = box.y + box.h * (.5 + track.radius * sin(end) / 480);
    accent = i;
  }
  for (let i = 0; i < samples; i++) {
    for (const { sweep, radius, picked } of tracks) {
      const theta = 105 * radians + i * sweep / samples;
      const r = radius + (i % 3 - 1) * 5;
      dots.add(.5 + r * cos(theta) / 480, .5 + r * sin(theta) / 480, 1.9 * box.w / 480, picked ? 1 : 0);
    }
  }
  return { box, dots, accent, tracks };
}

function lineDots(dots: PrintTrace, node: HTMLElement, box: Box, w: number, h: number, ink: number) {
  const values = node.dataset.line!.split(',').map(Number);
  const lowest = min(...values), span = max(1, max(...values) - lowest);
  for (let i = 0; i < 180; i++) {
    const t = i / 180 * (values.length - 1), j = Math.floor(t);
    const y = (mix(values[j], values[j + 1], t - j) - lowest) / span;
    dots.add((box.x + 4 + i * (box.w - 9) / 180) / w, (box.y + 6 + (1 - y) * (box.h - 10)) / h, 1.2, i > 171 ? 1 : ink);
  }
}

// On narrow screens start at the visible sparklines. Filtering may leave only the language list.
function sparklines(eco: HTMLElement, w: number, h: number): Field {
  const dots = new PrintTrace(1800);
  for (const row of eco.querySelectorAll<HTMLElement>('.rising')) {
    const line = boxOf(row.querySelector('.rise-line')!, eco, true, h);
    if (line.y < -line.h || line.y > h) continue;
    lineDots(dots, row, line, w, h, 0);
  }
  const marks = dots.count ? '.topics li' : '.language, .related a, .topics h3';
  for (const topic of eco.querySelectorAll<HTMLElement>(marks)) {
    const rect = boxOf(topic, eco, true, h);
    if (rect.y + rect.h < 0 || rect.y > h) continue;
    for (let i = 0; i < 30; i++) {
      dots.add((rect.x + i / 30 * rect.w) / w, (rect.y + rect.h * .78) / h, 1, 1);
    }
  }
  return { dots, box: { x: 0, y: 0, w, h } };
}

// Corresponding rows of the waves settle into the printed grid, column by column.
function bars(root: HTMLElement, box: Box, lanes: number, w: number): Field {
  const columns = Array.from(root.querySelectorAll<HTMLElement>('.bucket'), col => ({
    amount: Number(col.dataset.volume) * box.h,
    ink: col.classList.contains('current') ? 1 : 3,
  }));
  const samples = resolution(w);
  const dots = new PrintTrace(samples * lanes);
  const narrow = innerWidth <= 640;
  const step = narrow ? 4.6 : innerWidth <= 840 ? 5 : 6;
  const width = min(58, box.w / columns.length * (narrow ? .68 : innerWidth <= 1090 ? .62 : .57));
  const half = max(0, Math.floor((width / step - 1) / 2));
  for (let j = 0; j < samples; j++) {
    const pos = (j + .5) / samples * columns.length;
    const i = Math.floor(pos);
    const { amount, ink } = columns[i];
    const rows = max(1, Math.round(amount / step));
    const x = (i + .5) / columns.length + (Math.floor(fraction(pos) * (2 * half + 1)) - half) * step / box.w;
    for (let lane = 0; lane < lanes; lane++) {
      const row = Math.floor((lane + fraction(j * .618 + lane * .36)) / lanes * rows);
      dots.add(x, 1 - (rows - row - .5) * step / box.h, narrow ? 1.46 : 1.98, ink);
    }
  }
  return { box, dots };
}

function rankField(rank: HTMLElement, card: Box, w: number, h: number): Field | undefined {
  const graph = rank.querySelector<HTMLElement>('.dealt .show-back .momentum-plot');
  if (!graph && card.w > 0) return;
  const dots = new PrintTrace(900);
  if (!card.w) {
    // The compact layout can be switched to the index instead of the deck.
    const list = rank.querySelector<HTMLElement>('.rank-index')!;
    const frame = rank.getBoundingClientRect();
    const rect = list.getBoundingClientRect();
    Object.assign(card, { x: rect.x, y: rect.y - frame.y, w: rect.width, h: rect.height });
    for (const item of list.querySelectorAll('.index-item')) {
      const row = item.getBoundingClientRect();
      for (let i = 0; i < 70; i++) dots.add((row.x + row.width * i / 70) / w,
        (row.y - frame.y + row.height * .95) / h, .86, item.getAttribute('aria-pressed') === 'true' ? 1 : 0);
    }
  } else if (graph) {
    const rect = { x: card.x, y: card.y, w: graph.offsetWidth, h: graph.offsetHeight };
    for (let node: HTMLElement | null = graph; node && !node.classList.contains('card-side'); node = node.offsetParent as HTMLElement | null) {
      rect.x += node.offsetLeft;
      rect.y += node.offsetTop;
    }
    lineDots(dots, graph, rect, w, h, 1);
  }
  return { dots, box: { x: 0, y: 0, w, h } };
}

export function measureScene(mode: Cut, before: HTMLElement, after: HTMLElement, w: number, h: number): Scene {
  const rect = (frame: HTMLElement, selector: string) => boxOf(frame.querySelector(selector)!, frame, frame === before, h);
  const origin: [number, number] = [w / 2, h / 2];
  const canvasField = (frame: HTMLElement, query: string, box: Box): Field => {
    const canvas = frame.querySelector<HTMLCanvasElement>(query);
    const dots = canvas && readTrace(canvas);
    if (dots?.count) return { dots, box };
    const fallback = new PrintTrace(1);
    fallback.add(.5, .5, 1, 1, 0);
    return { box, dots: fallback };
  };
  const language = (frame: HTMLElement) => {
    const orbit = frame.querySelector<HTMLElement>('.language-orbit')!;
    const box = rect(frame, '.language-orbit');
    if (frame === before && box.y + box.h * .54 < 0) {
      const points = sparklines(frame, w, h);
      origin[0] = w * .72;
      origin[1] = h * .48;
      return points;
    }
    return trackField(orbit, box, w, origin);
  };
  if (mode === 'collect' || mode === 'unwind') {
    const rank = mode === 'collect' ? after : before;
    const area = rect(rank, '.deck-area');
    const pile = rank.querySelector<HTMLElement>('.card-pile')!;
    // Use layout coordinates here. The whole pile may already be rotating away.
    const card = { x: area.x + pile.offsetLeft, y: area.y + pile.offsetTop, w: pile.offsetWidth, h: pile.offsetHeight };
    const canvas = rank.querySelector<HTMLCanvasElement>('.dealt .project-print')!;
    const ratio = canvas.width / canvas.height;
    const art = rank.querySelector<HTMLElement>('.dealt .card-art')!;
    const imageH = min(canvas.offsetHeight, canvas.offsetWidth / ratio);
    const imageW = imageH * ratio;
    const artBox = { x: card.x + (card.w - imageW) / 2, y: card.y + art.offsetTop + canvas.offsetTop + (canvas.offsetHeight - imageH) / 2, w: imageW, h: imageH };
    const print = rankField(rank, card, w, h) ?? canvasField(rank, '.dealt .project-print', artBox);
    if (mode === 'collect') {
      const flow = canvasField(before, '.atlas', rect(before, '.atlas'));
      return { mode, w, h, from: flow, to: print, origin, card };
    }
    return { mode, w, h, from: print, to: language(after), origin, card };
  }
  const plot = mode === 'weave' ? after : before;
  const chart = bars(plot, rect(plot, '.history-plot'), mode === 'weave' ? 6 : 9, w);
  if (mode === 'weave') return { mode, w, h, from: language(before), to: chart, origin };
  const earth = canvasField(after, '.epilogue canvas', rect(after, '.epilogue canvas'));
  const cursor = rect(before, '.plot-focus');
  origin[0] = cursor.x + cursor.w / 2;
  origin[1] = cursor.y + cursor.h / 2;
  return { mode, w, h, from: chart, to: earth, origin };
}

const inks = ['#1b201c', '#f45121', '#faf9f1', '#797f76', '#ff7544', '#fb6a39', '#b9d9ff', '#8cd5ae', '#f6ca71', '#d8c8fa'];
const peak = (s: number, center: number, spread: number) => max(0, 1 - Math.abs(s - center) / spread);

export function iris(scene: Scene, p: number) {
  const [x, y] = scene.origin;
  return ramp(p, .08, .82) * Math.hypot(max(x, scene.w - x), max(y, scene.h - y));
}

function heartbeat(t: number) {
  return -.036 * peak(t, .335, .05) + .058 * peak(t, .438, .024) -
    .248 * peak(t, .472, .018) + .19 * peak(t, .501, .017) -
    .066 * peak(t, .54, .036) - .04 * peak(t, .64, .06);
}

// Each passage has one intermediate form, retraced exactly when the scroll reverses.
export function drawScene(ctx: CanvasRenderingContext2D, scene: Scene, p: number) {
  const { w, h, from, to, mode, origin, card } = scene;
  ctx.clearRect(0, 0, w, h);
  const exposure = ramp(p, .015, .20) * (1 - ramp(p, .77, .983));
  if (!exposure || !from.dots.count || !to.dots.count) return;
  const a = from.dots.positions, b = to.dots.positions;
  const layers = mode === 'home' ? 9 : 6;
  const samples = resolution(w);
  const n = samples * layers;
  const span = min(w * .423, h * .62);
  const darkRadius = iris(scene, p);
  const small = w < 600 ? .79 : 1;
  const advance = ramp(p, .12, .87);
  const accent = from.accent ?? to.accent ?? 2;
  const pulse = mode === 'home' ? new Path2D() : null;
  const planet = closingGlobe(to.box.w, to.box.h).w * .418;
  const amplitude = min(h, w * 1.19);
  for (let i = 0; i < n; i++) {
    const u = i / n;
    const lane = i % layers;
    const step = Math.floor(i / layers);
    const t = step / samples;
    const phase = t * tau;
    const j = Math.floor(u * from.dots.count) * 5;
    const k = Math.floor((mode === 'home' ? (8 - lane + t) / 9 : u) * to.dots.count) * 5;
    const stagger = fraction((i + 13) * .618034);
    // The small delay travels along a strand, rather than scattering neighboring points.
    const delay = .5 + .45 * sin(phase * 1.4 + lane * .72) + .05 * (stagger * 2 - 1);
    const depart = ramp(p, .045 + delay * .058, .399 + delay * .072);
    const arrive = mode === 'unwind' ? ramp(p, .482 + delay * .036, .817 + delay * .055) :
      ramp(p, .512 + delay * .052, .872 + delay * .068);
    const sx = from.box.x + a[j] * from.box.w;
    const sy = from.box.y + a[j + 1] * from.box.h;
    let ex = to.box.x + b[k] * to.box.w;
    let ey = to.box.y + b[k + 1] * to.box.h;
    let gx = 0, gy = 0, tint = 0, size = 1, depth = 1;
    if (mode === 'collect' && card) {
      // The branches close in on the print area following a twisted loop.
      const angle = phase - advance * 1.88 + lane * .04;
      const z = sin(angle);
      const width = min(card.w, card.h * .9) * mix(.603, .336, advance);
      const r = width * (.91 + .09 * cos(angle * 3) + (lane - 2.5) * .036);
      gx = card.x + card.w * .50 + r * cos(angle);
      gy = card.y + card.h * (.41 - .117 * advance) + r * (.37 * sin(2 * angle) - .16 * cos(angle)) +
        (lane - 2.5) * width * .048 * sin(3 * angle + advance);
      size = 1.73 + .55 * z;
      depth = .77 + .23 * z;
      tint = lane === 1 ? 2 : lane % 2 ? 1 : 4;
    } else if (mode === 'unwind' && to.tracks) {
      // Maintain each arc's order around the ellipse while its sweep contracts.
      const track = to.tracks[lane];
      const theta = 105 * radians + mix(phase + advance * 1.3 + lane * .06, t * track.sweep, arrive);
      const r = span * (.99 - lane * .104);
      const tilt = (lane - 2.5) * .196 + (advance - .5) * .78;
      const x = cos(theta) * r, y = sin(theta) * r * (.40 + lane * .042);
      gx = mix(w * .64, w * .36, advance) + x * cos(tilt) - y * sin(tilt);
      gy = h * .49 + x * sin(tilt) + y * cos(tilt);
      const radius = (track.radius + (step % 3 - 1) * 5) * to.box.w / 480;
      ex = to.box.x + to.box.w * .5 + radius * cos(theta);
      ey = to.box.y + to.box.h * .5 + radius * sin(theta);
      size = 1.91 + .66 * sin(theta);
      depth = .76 + .24 * sin(theta);
      tint = lane === accent ? 1 : 0;
    } else if (mode === 'weave') {
      // The selected language is the highlighted strand on the way to the histogram.
      gx = w * (1.066 * t - .033);
      const wave = .108 * sin(phase * 1.6 - advance * 4 + lane * .47) + .045 * sin(phase * 3.3 + lane * .28);
      gy = h * (.5 + .063 * ramp(p, .48, .72)) + amplitude * (wave + (lane - 2.5) * .055 + .036 * cos(phase + lane * .6));
      tint = lane === accent ? 1 : 2;
      size = lane === accent ? 2.24 : 1.68;
      depth = lane === accent ? 1 : .56 + lane * .06;
    } else {
      // A single pulse opens into curved lines of latitude on the last globe.
      const band = lane - 4;
      gx = w * (1.066 * t - .033);
      gy = h * .49 + amplitude * (heartbeat(t) + band * (.006 + .006 * sin(phase * 2.6 + advance * 4)) +
          .022 * sin(phase - advance * 3));
      const curl = ramp(p, .505 + .038 * delay, .762 + .026 * delay);
      const latitude = band * .253;
      const longitude = (t - .5) * Math.PI;
      const xx = planet * sin(longitude) * cos(latitude);
      const yy = planet * (sin(latitude) * .924 + .38 * cos(longitude) * cos(latitude));
      const land = ramp(p, .689 + delay * .065, .875 + delay * .055);
      gx = mix(gx, to.box.x + to.box.w * .5 + xx * .9895 + yy * .1445, curl);
      gy = mix(gy, to.box.y + to.box.h * .5 + yy * .9895 - xx * .1445, curl);
      ex = mix(gx, ex, land);
      ey = mix(gy, ey, land);
      tint = 1;
      depth = .99 - Math.abs(band) * .133;
      size = lane === 4 ? 2 : 1.3;
    }
    const x = mix(mix(sx, gx, depart), ex, arrive);
    const y = mix(mix(sy, gy, depart), ey, arrive);
    const inkChange = mode === 'home' ? ramp(p, .648, .90) : arrive;
    let color = depart < .11 + stagger * .62 ? a[j + 3] : inkChange > .21 + stagger * .61 ? b[k + 3] : tint;
    if (mode === 'weave' && (color === 2 || color === 0)) {
      color = (x - origin[0]) ** 2 + (y - origin[1]) ** 2 <= darkRadius ** 2 ? 2 : 0;
    }
    let weight = mix(mix(a[j + 4], depth, depart), b[k + 4], inkChange);
    if (mode === 'collect') {
      // Fade a recycled point before its source wraps from one edge to the other.
      // Once it reaches the loop, its original x position no longer matters.
      const edge = Math.min(a[j], 1 - a[j]);
      weight *= mix(ramp(edge, -.033, .003), 1, ramp(depart, .988, 1));
    }
    const radius = mix(mix(a[j + 2], size * small, depart), b[k + 2], inkChange);
    ctx.fillStyle = inks[color];
    ctx.globalAlpha = min(1, weight * exposure);
    ctx.beginPath();
    ctx.arc(x, y, max(.42, radius), 0, tau);
    ctx.fill();
    if (pulse && lane === 4) pulse.lineTo(x, y);
    const marker = Math.floor(samples * fraction(.09 + lane * .182 + advance * .55));
    if (step === marker && mode !== 'home') {
      const reveal = ramp(p, .3, .48) * (1 - ramp(p, .54, .73));
      ctx.globalAlpha = reveal * .16;
      ctx.beginPath();
      ctx.arc(x, y, 11 * small, 0, tau);
      ctx.fill();
      ctx.globalAlpha = reveal;
      ctx.beginPath();
      ctx.arc(x, y, 4.4 * small, 0, tau);
      ctx.fill();
    }
  }
  if (pulse) {
    ctx.globalAlpha = ramp(p, .37, .45) * (1 - ramp(p, .59, .69));
    ctx.strokeStyle = inks[1];
    ctx.lineWidth = 2.7 * small;
    ctx.lineJoin = 'round';
    ctx.stroke(pulse);
  }
  ctx.globalAlpha = 1;
}
