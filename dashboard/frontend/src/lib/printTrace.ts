// The transition renderer uses projected locations from the live illustrations.
// Coordinates are local to each source rectangle, so no bitmap readback is needed.
export class PrintTrace {
  readonly positions: Float32Array;
  count = 0;
  constructor(capacity: number) {
    this.positions = new Float32Array(capacity * 5);
  }
  add(x: number, y: number, radius: number, ink: number, alpha = 1) {
    const k = this.count * 5;
    if (k >= this.positions.length) return;
    this.positions[k] = x;
    this.positions[k + 1] = y;
    this.positions[k + 2] = radius;
    this.positions[k + 3] = ink;
    this.positions[k + 4] = alpha;
    this.count++;
  }
}

const traces = new WeakMap<HTMLCanvasElement, PrintTrace>();
export const readTrace = (canvas: HTMLCanvasElement) => traces.get(canvas);

export function recordTrace(canvas: HTMLCanvasElement, capacity: number) {
  let trace = traces.get(canvas);
  if (!trace) {
    trace = new PrintTrace(capacity);
    traces.set(canvas, trace);
  }
  trace.count = 0;
  return trace;
}
