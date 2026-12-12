import { landRows } from '../data/land';
import { recordTrace } from './printTrace';

const tau = Math.PI * 2;
const rad = Math.PI / 180;
const orange = '#f45121';
type Context = CanvasRenderingContext2D;
type Box = { x: number; y: number; w: number; h: number };
export function ramp(t: number, a: number, b: number) {
  const x = Math.max(0, Math.min(1, (t - a) / (b - a)));
  return x * x * (3 - 2 * x);
}

function disc(ctx: Context, x: number, y: number, size: number, color: string) {
  ctx.beginPath();
  ctx.arc(x, y, size, 0, tau);
  ctx.fillStyle = color;
  ctx.fill();
}

const dots: number[][] = [];
for (const [latitude, ...ranges] of landRows) {
  const y = Math.sin(latitude * rad);
  const radius = Math.cos(latitude * rad);
  const spacing = 1.05 / radius;
  for (let i = 0; i < ranges.length; i += 2) {
    for (let lon = Math.ceil(ranges[i] / spacing) * spacing; lon < ranges[i + 1]; lon += spacing) {
      dots.push([radius * Math.sin(lon * rad), y, radius * Math.cos(lon * rad)]);
    }
  }
}

// Illustrative activity hubs. Routes are projected on the same sphere as the coastlines.
const hubs = [[121,31],[77,13],[139,36],[104,1],[13,52],[37,56],[18,-34],[151,-34],
  [55,25],[2,49],[116,40],[31,30],[127,37],[73,19],[-122,38],[-74,41],[-46,-23],[-99,19],
  [107,-6],[103,31],[24,60],[90,24],[114,22],[101,14],[4,6],[36,-1],[-1,51],[28,41],[100,54]];
const routes = [[0,1],[0,3],[0,4],[0,7],[0,12],[2,3],[4,8],[4,5],[4,1],[4,14],[5,10],[6,1],
  [6,11],[7,3],[7,14],[8,11],[8,13],[9,15],[10,2],[10,1],[12,14],[13,3],[14,15],[14,17],
  [15,16],[15,26],[16,17],[18,7],[19,22],[20,21],[22,23],[24,25],[25,8],[27,21],[28,0]];

// Share the ending globe's projection with the incoming lines of latitude.
export function closingGlobe(width: number, height: number) {
  const size = Math.min(width * 1.02, height * 1.067);
  return { x: (width - size) / 2, y: height * .5 - size * .49, w: size, h: size };
}

export function globe(ctx: Context, box: Box, angle: number, time: number, progress: number,
  capture?: { width: number; height: number }) {
  const imprint = capture && recordTrace(ctx.canvas, 18000);
  const zoom = ramp(progress, 0.01, 0.2);
  const r = Math.min(box.w * 0.418, box.h * 0.431) * (1 + zoom * zoom * 2.9);
  const cx = box.x + box.w / 2;
  const cy = box.y + box.h * 0.49;
  const yaw = angle + zoom * 0.57;
  const sin = Math.sin(yaw), cos = Math.cos(yaw);
  const tilt = 0.38 - zoom * 0.19;
  const st = Math.sin(tilt), ct = Math.cos(tilt);
  function project(lon: number, lat: number) {
    const x = (lon * rad - yaw);
    const y = lat * rad;
    const z = Math.cos(x) * Math.cos(y);
    return [r * Math.sin(x) * Math.cos(y), r * (z * st - Math.sin(y) * ct), z * ct + Math.sin(y) * st];
  }
  ctx.save();
  ctx.translate(cx, cy);
  ctx.rotate(-0.145);
  ctx.strokeStyle = '#abaa9e';
  ctx.lineWidth = 0.75;
  for (const [slope, depth] of [[-0.28, 0.29], [0.46, 0.52]]) {
    ctx.beginPath();
    ctx.ellipse(0, 0, r * 1.16, r * depth, slope, 0, tau);
    ctx.stroke();
  }
  const ocean = ctx.createRadialGradient(-r * 0.45, -r * 0.55, r * 0.03, 0, 0, r);
  ocean.addColorStop(0, '#fffffc');
  ocean.addColorStop(0.78, '#f4f4ef');
  ocean.addColorStop(1, '#e5e6df');
  ctx.beginPath();
  ctx.arc(0, 0, r, 0, tau);
  ctx.fillStyle = ocean;
  ctx.fill();
  ctx.strokeStyle = '#a5a89f';
  ctx.stroke();
  ctx.strokeStyle = 'rgba(44,50,45,.21)';
  ctx.lineWidth = 0.6;
  const grid = (meridian: boolean, degree: number) => {
    ctx.beginPath();
    let visible = false;
    for (let step = -180; step <= 180; step += 2) {
      const [x, y, z] = meridian ? project(degree, step / 2) : project(step, degree);
      if (z >= 0) {
        if (visible) ctx.lineTo(x, y);
        else ctx.moveTo(x, y);
      }
      visible = z >= 0;
    }
    ctx.stroke();
  };
  for (let i = -180; i < 180; i += 15) grid(true, i);
  for (let i = -75; i <= 75; i += 15) grid(false, i);
  const dot = r * 0.0122;
  ctx.fillStyle = '#1c211e';
  ctx.beginPath();
  for (const [a, b, c] of dots) {
    const z = a * sin + c * cos;
    const depth = z * ct + b * st;
    if (depth < 0) continue;
    const x = r * (a * cos - c * sin);
    const y = r * (z * st - b * ct);
    const size = dot * (0.32 + 0.68 * Math.sqrt(depth)) / 2;
    if (imprint && capture) {
      const sx = (cx + x * Math.cos(.145) + y * Math.sin(.145)) / capture.width;
      const sy = (cy - x * Math.sin(.145) + y * Math.cos(.145)) / capture.height;
      if (sx >= 0 && sx <= 1 && sy >= 0 && sy < 1) imprint.add(sx, sy, size, 0);
    }
    ctx.moveTo(x + size, y);
    ctx.arc(x, y, size, 0, tau);
  }
  ctx.fill();
  const projected = hubs.map(([x, y]) => project(x, y));
  routes.forEach(([a,b], i) => {
    const [x,y,z] = projected[a], [u,v,w] = projected[b];
    if (Math.min(z,w) < -.075) return;
    ctx.globalAlpha = ramp(Math.min(z,w), -.075, .13);
    const distance = Math.hypot(x-u, y-v);
    const mx = (x+u)/2 + (v-y) * 0.13;
    const my = (y+v)/2 - distance * (0.25 + i % 4 * 0.095);
    ctx.beginPath();
    ctx.moveTo(x, y);
    ctx.quadraticCurveTo(mx, my, u, v);
    ctx.strokeStyle = i%3 ? 'rgba(245,75,19,.72)' : 'rgba(239,72,16,.45)';
    ctx.lineWidth = Math.max(0.8, r / 245);
    ctx.stroke();
    const t = (i * 0.317 + time * (0.21 + (i % 4) * 0.06) + zoom) % 1;
    const k = 1 - t;
    disc(ctx, k*k*x + 2*k*t*mx + t*t*u, k*k*y + 2*k*t*my + t*t*v, r * 0.009, orange);
  });
  projected.forEach(([x,y,z], i) => {
    if (z < 0) return;
    ctx.globalAlpha = ramp(z, 0, .12);
    const radius = r * (i < 11 ? 0.02 : 0.013);
    const pulse = (time * 0.45 + i * 0.21) % 1;
    disc(ctx, x, y, radius * (1.4 + pulse * 2), 'rgba(253,73,16,' + (1 - pulse) * 0.26 + ')');
    disc(ctx, x, y, radius + 1.1, '#fffaf0');
    disc(ctx, x, y, radius, orange);
  });
  ctx.globalAlpha = 1;
  ctx.lineWidth = 0.9;
  ctx.strokeStyle = 'rgba(33,38,35,.49)';
  ctx.beginPath();
  ctx.ellipse(0, 0, r * 1.16, r * 0.29, -0.28, 0, Math.PI);
  ctx.stroke();
  const orbit = time * 0.18 + 2.52;
  ctx.rotate(-0.28);
  disc(ctx, Math.cos(orbit) * r * 1.16, Math.sin(orbit) * r * 0.29, Math.max(3, r * 0.018), '#1b1d19');
  ctx.restore();
}

const palette = ['#fb6a39', '#b9d9ff', '#8cd5ae', '#f6ca71', '#d8c8fa'];

// The right column locates the filter and category labels, not the edges of the river.
// All strands start and finish beyond the viewport, including on a narrow phone.
function river(ctx: Context, box: Box, screen: Box, time: number, p: number, filtered: boolean, distribution: number[], selected: number) {
  const sift = ramp(p, 0.33, 0.54);
  const split = ramp(p, 0.63, 0.85);
  const { x, y, w, h } = box;
  const compact = x < screen.w * .28;
  const length = w - split * (innerWidth <= 1030 ? 94 : 113);
  const gate = .45;
  const margin = Math.max(28, .04 * screen.w);
  const reach = screen.w + margin * 2;
  const local = (xx: number) => (xx - x) / length;
  const ribbon = (xx: number, t: number, seed: number) => {
    const main = .5 + Math.sin(t * 5.4 + time * .48 + seed) * .122 * (1 - split)
      + Math.cos(t * 9 + seed * 4 + time * .25) * .1 * (1 - sift);
    if (compact || xx >= x * 1.12) return main;
    // A lower loop passes below the copy, then rises into the sorting gate.
    const s = xx / x;
    const left = .645 - .298 * Math.cos(s * 5.5 + .34 * Math.sin(time * .29) + seed * .66)
      + .064 * Math.sin(time * .4 + seed * 2.1 + s * 6);
    return left + (main - left) * ramp(s, .46, 1.12);
  };
  const label = x + length;
  const lineCount = compact ? 38 : 58;
  const segments = Math.max(112, Math.min(274, Math.ceil(screen.w / 7)));
  ctx.save();
  ctx.translate(0, y);
  for (let i = 0; i < lineCount; i++) {
    const seed = i / lineCount;
    const channel = i % 5;
    ctx.beginPath();
    for (let k = 0; k <= segments; k++) {
      const xx = k / segments * reach - margin;
      const t = local(xx);
      const divide = split * ramp(t, .25, .94);
      const a = ribbon(xx, t, seed) + (seed - .5) * (.22 + .145 * Math.sin(t * 8 - time * .5));
      const exit = ((channel + .5) / 5) + (seed - .5) * .009;
      ctx.lineTo(xx, h * (a + (exit - a) * divide));
    }
    ctx.strokeStyle = split > .5 ? palette[channel] + (channel === selected ? '64' : '23') : 'rgba(208,223,214,.128)';
    ctx.lineWidth = compact ? .66 : .79;
    ctx.stroke();
  }
  if (sift > 0 && split < 1) {
    const gateX = x + length * gate;
    ctx.globalAlpha = sift * (1 - split);
    ctx.fillStyle = filtered ? '#f96b38' : '#88d7b3';
    ctx.fillRect(gateX, h * .06, 1.6, h * .88);
    for (let i = 0; i < 22; i++) ctx.fillRect(gateX - 6, h * (.06 + .04 * i), 5, 1);
    ctx.globalAlpha = 1;
  }
  const count = Math.min(3400, Math.ceil(screen.w * (compact ? 1.8 : 1.63)));
  const trace = split > .96 ? recordTrace(ctx.canvas, 3400) : null;
  const bins: number[] = [];
  distribution.forEach((amount, i) => { for (let n = 0; n < amount; n++) bins.push(i); });
  for (let i = 0; i < count; i++) {
    const seed = i * .618034 % 1;
    const bot = (i * 71 % 500) < 68;
    const lane = bins[(i * 31) % bins.length];
    const speed = (.092 + .083 * (i % 7) / 7) * Math.max(325, screen.w * (compact ? .9 : .48));
    const xx = (i * .35113 + time * speed / reach + p * .78) % 1 * reach - margin;
    const t = local(xx);
    const pass = ramp(t, gate - .03, .79) * sift;
    const divide = split * ramp(t, .25, .94);
    const noise = i * .41421 % 1 - .5;
    const spread = (seed - .5) * (.21 + .13 * Math.sin(t * 8 - time * .5)) + noise * .21;
    let yy = (ribbon(xx, t, seed) + spread * (1 - pass * .48)) * h;
    if (bot && filtered) yy += pass * (h * (.81 + noise * .07) - yy);
    yy = yy * (1 - divide) + ((lane + .5) * .2 + noise * .049) * h * divide;
    const size = (i % 9 === 0 ? 3.45 : 1.94) * (compact ? .79 : 1);
    let alpha = .48 + seed * .52;
    if (lane !== selected) alpha *= 1 - divide * .35;
    if (filtered && bot) alpha *= 1 - split * ramp(t, .38, .57);
    if (!compact) alpha *= .80 + .20 * ramp(xx, x * .44, x * 1.04);
    alpha *= 1 - split * .95 * ramp(xx, label - 18, label + 16) * (1 - ramp(xx, x + w - 6, x + w + 30));
    ctx.globalAlpha = alpha;
    ctx.fillStyle = divide > .28 ? palette[lane] : bot ? '#ff602e' : '#f4f6ed';
    // Keep exactly one slot per particle, including those in the overscan.
    // Removing a slot would reassign every later strand on the next frame.
    if (trace) {
      const ink = divide > .28 ? 5 + lane : bot ? 1 : 2;
      trace.add((xx + size / 2) / screen.w, (y + yy + size / 2) / screen.h, size * .57, ink, alpha);
    }
    ctx.fillRect(xx, yy, size, size);
  }
  ctx.restore();
}

// Both atlases use the same angular velocity. Grabbing the globe suspends the
// automatic turn without changing longitude. Releasing resumes from that meridian.
export function globeMotion(handle: HTMLElement, start: number, redraw: () => void) {
  let longitude = start, grip: { id: number; x: number; longitude: number } | undefined;
  const down = (event: PointerEvent) => {
    if (!event.isPrimary || event.button !== 0 || (event.target as Element).closest('button,a')) return;
    handle.setPointerCapture(event.pointerId);
    grip = { id: event.pointerId, x: event.clientX, longitude };
  };
  const move = (event: PointerEvent) => {
    if (!grip || event.pointerId !== grip.id) return;
    longitude = grip.longitude - (event.clientX - grip.x) * 4 / Math.max(1, handle.offsetWidth);
    redraw();
  };
  const release = (event: PointerEvent) => { if (grip?.id === event.pointerId) grip = undefined; };
  handle.addEventListener('pointerdown', down);
  handle.addEventListener('pointermove', move);
  handle.addEventListener('lostpointercapture', release);
  return {
    get angle() { return longitude; },
    advance(dt: number) { if (!grip) longitude = (longitude + dt * tau / 56) % tau; },
    dispose() {
      handle.removeEventListener('pointerdown', down);
      handle.removeEventListener('pointermove', move);
      handle.removeEventListener('lostpointercapture', release);
    },
  };
}

export function mountAtlas(canvas: HTMLCanvasElement, simple: boolean) {
  const ctx = canvas.getContext('2d')!;
  const container = canvas.parentElement!;
  const windowEl = container.querySelector<HTMLElement>('[data-globe]')!;
  const diagram = container.querySelector<HTMLElement>('[data-diagram]')!;
  let width = 0, height = 0;
  let map: Box, flow: Box;
  let frame = 0, previous = 0, clock = 0, p = 0, painted = -1;
  let filtered = true, paused = false, inView = false;
  let distribution = [34, 29, 24, 8, 5];
  const world = globeMotion(windowEl, 1.22, schedule);
  const reduced = matchMedia('(prefers-reduced-motion: reduce)');
  let selected = 0;
  function draw() {
    ctx.clearRect(0, 0, width, height);
    const cx = map.x + map.w / 2, cy = map.y + map.h * .49;
    const opening = ramp(p, .075, .197);
    if (simple || opening < 1) {
      globe(ctx, map, world.angle, clock, simple ? 0 : p);
    }
    if (!simple && opening <= 0) return;
    ctx.save();
    if (simple) {
      ctx.beginPath();
      ctx.rect(0, diagram.closest<HTMLElement>('.flow-content')!.offsetTop, width, height);
    } else {
      ctx.beginPath();
      ctx.arc(cx, cy, opening * Math.hypot(width, height), 0, tau);
    }
    ctx.clip();
    ctx.fillStyle = '#141715';
    ctx.fillRect(0, 0, width, height);
    river(ctx, flow, { x: 0, y: 0, w: width, h: height }, clock, p, filtered, distribution, selected);
    ctx.restore();
  }
  function loop(now: number) {
    frame = 0;
    if (!inView || document.hidden || container.hasAttribute('data-parked')) return;
    if (!paused && !reduced.matches) {
      if (p === painted && now - previous < 31) {
        frame = requestAnimationFrame(loop);
        return;
      }
      const dt = Math.min(.065, (now - previous) / 1000);
      clock += dt;
      if (simple || p < .21) world.advance(dt);
      previous = now;
      frame = requestAnimationFrame(loop);
    }
    draw();
    painted = p;
  }
  function schedule() {
    if (!frame && inView && !document.hidden) frame = requestAnimationFrame(loop);
  }
  function measure() {
    const box = canvas.getBoundingClientRect();
    const local = (el: HTMLElement) => {
      const rect = el.getBoundingClientRect();
      return { x: rect.left - box.left, y: rect.top - box.top, w: rect.width, h: rect.height };
    };
    map = local(windowEl);
    flow = local(diagram);
    width = box.width;
    height = box.height;
    const dpr = Math.min(devicePixelRatio || 1, 2);
    canvas.width = Math.round(width * dpr);
    canvas.height = Math.round(height * dpr);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    schedule();
  }
  const resize = new ResizeObserver(measure);
  [canvas, diagram, windowEl].forEach(el => resize.observe(el));
  const visibility = new IntersectionObserver(([entry]) => {
    inView = entry.isIntersecting;
    schedule();
  }, { rootMargin: '-' + document.querySelector('header')!.offsetHeight + 'px 0px 0px' });
  visibility.observe(canvas);
  document.addEventListener('visibilitychange', schedule);
  reduced.addEventListener('change', schedule);
  measure();
  return {
    seek(progress: number) { p = progress; schedule(); },
    configure(active: boolean, stop: boolean, parts: number[], position: number | undefined, category: number) {
      selected = category;
      filtered = active;
      paused = stop;
      distribution = parts;
      if (position !== undefined) p = position;
      schedule();
    },
    destroy() {
      cancelAnimationFrame(frame);
      resize.disconnect();
      visibility.disconnect();
      document.removeEventListener('visibilitychange', schedule);
      reduced.removeEventListener('change', schedule);
      world.dispose();
    },
  };
}
