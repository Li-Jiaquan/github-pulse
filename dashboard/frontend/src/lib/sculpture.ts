import { recordTrace } from './printTrace';

// Object-space points are kept across frames. Only the camera and light move.
export interface Sculpture {
  loops: number;
  turns: number;
  twist: number;
  thickness: number;
  tilt: number;
}
export type Pigment = 'ink' | 'paper' | 'orange';

const colors = {
  ink: [[255, 103, 48], [255, 235, 196], [223, 69, 22]],
  orange: [[26, 27, 23], [255, 237, 204], [55, 27, 14]],
  paper: [[23, 27, 23], [242, 69, 18], [63, 64, 58]],
};

const tau = Math.PI * 2;
const { sin, cos } = Math;
const rings = 264;
const sides = 48;
const count = rings * sides;
const models = new WeakMap<Sculpture, Float32Array>();

function model(profile: Sculpture) {
  const stored = models.get(profile);
  if (stored) return stored;
  const { loops, turns, twist, tilt, thickness } = profile;
  const points = new Float32Array(count * 3);
  let cursor = 0;
  for (let ring = 0; ring < rings; ring++) {
    const t = ring * tau / rings;
    const angle = t * turns + tilt;
    const tube = thickness * (.86 + .14 * cos(t * twist));
    const radius = .77 + .19 * cos(t * loops);
    const height = .355 * sin(t * loops + .65);
    for (let side = 0; side < sides; side++) {
      const theta = side * tau / sides + t * twist;
      const r = radius + tube * cos(theta);
      points[cursor++] = r * cos(angle);
      points[cursor++] = r * sin(angle);
      points[cursor++] = height + tube * sin(theta);
    }
  }
  models.set(profile, points);
  return points;
}

// One reusable frame buffer for the entire deck. Each canvas retains its last frame.
export function makeRenderer(width: number, height: number) {
  const frame = new ImageData(width, height);
  const pixels = frame.data;
  const depthMap = new Uint16Array(width * height);
  const projected = new Float32Array(count * 3);

  return function render(
    ctx: CanvasRenderingContext2D,
    profile: Sculpture & { paper: Pigment },
    elapsed: number,
  ) {
    const points = model(profile);
    const palette = colors[profile.paper];
    const trace = recordTrace(ctx.canvas, Math.ceil(count / 7));
    const yaw = elapsed * .34;
    const pitch = 1.14 + .14 * sin(elapsed * .54);
    const roll = profile.tilt * .82 + .10 * sin(elapsed * .38);
    const cy = cos(yaw), sy = sin(yaw), cp = cos(pitch), sp = sin(pitch);
    const cr = cos(roll), sr = sin(roll);
    let left = Infinity, right = -Infinity, top = Infinity, bottom = -Infinity;
    for (let i = 0; i < points.length; i += 3) {
      const px = points[i], py = points[i + 1], pz = points[i + 2];
      const dx = px * cy - py * sy;
      const dy = px * sy + py * cy;
      const up = dy * cp - pz * sp;
      const z = dy * sp + pz * cp;
      const perspective = 6.3 / (6.3 - z);
      const x = (dx * cr - up * sr) * perspective;
      const y = (dx * sr + up * cr) * perspective;
      projected[i] = x;
      projected[i + 1] = y;
      projected[i + 2] = z;
      left = Math.min(left, x);
      right = Math.max(right, x);
      top = Math.min(top, y);
      bottom = Math.max(bottom, y);
    }
    // Uniform camera fit keeps the silhouette clear of the type while it turns.
    const scale = Math.min(width * .91 / (right - left), height * .91 / (bottom - top));
    const cx = width * .5 - (left + right) * scale * .5;
    const cyScreen = height * .5 - (top + bottom) * scale * .5;
    pixels.fill(0);
    depthMap.fill(0);
    const light = elapsed * 4.5;
    for (let i = 0, id = 0; i < projected.length; i += 3, id++) {
      const x = projected[i] * scale + cx;
      const y = projected[i + 1] * scale + cyScreen;
      const z = projected[i + 2];
      const depth = Math.min(1, Math.max(0, (z + 1.36) / 2.72));
      const side = id % sides;
      const band = (Math.floor(id / sides) + side * 2 + light) % 88;
      const shine = band < 7 ? 1 - Math.abs(band / 3.5 - 1) : 0;
      const base = palette[side % 8 === 0 ? 2 : 0];
      const red = base[0] + (palette[1][0] - base[0]) * shine;
      const green = base[1] + (palette[1][1] - base[1]) * shine;
      const blue = base[2] + (palette[1][2] - base[2]) * shine;
      const alpha = 46 + 209 * depth;
      const radius = width * (.00079 + .00185 * depth) * (1 + .38 * shine);
      if (id % 7 === 0) trace.add(x / width, y / height, radius * .75, profile.paper === 'ink' ? 1 : 0, alpha / 255);
      const bound = radius + .5;
      const r2 = bound * bound;
      const inv = .5 / radius;
      const distance = 1 + Math.floor(depth * 65534);
      // Depth-tested, antialiased circular splats. No per-point allocation or per-frame sorting.
      for (let row = Math.ceil(y - bound); row <= y + bound; row++) {
        const dy = row - y;
        const rem = r2 - dy * dy;
        for (let col = Math.ceil(x - bound); col <= x + bound; col++) {
          const dx = col - x;
          const area = rem - dx * dx;
          if (area <= 0) continue;
          const k = row * width + col;
          if (depthMap[k] > distance) continue;
          const offset = k * 4;
          const opacity = Math.min(1, area * inv) * alpha;
          if (opacity < pixels[offset + 3] * .5) continue;
          depthMap[k] = distance;
          pixels[offset] = red;
          pixels[offset + 1] = green;
          pixels[offset + 2] = blue;
          pixels[offset + 3] = opacity;
        }
      }
    }
    ctx.putImageData(frame, 0, 0);
  };
}
