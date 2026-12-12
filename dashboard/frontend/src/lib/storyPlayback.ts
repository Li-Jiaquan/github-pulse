export const motionQuery = '(prefers-reduced-motion: no-preference) and (min-height: 646px), ' +
  '(prefers-reduced-motion: no-preference) and (min-width: 841px) and (min-height: 581px)';
export const beats = [.29, .58, 1];
const tolerance = 2;
const timing = { globe: 1850, filter: 1250, split: 1400, chapter: 1850 };

// Join two mirrored Hermite curves. Keep moving as the particle motif forms,
// but let it stay legible instead of reaching peak speed at the midpoint.
function progressAt(t: number, middleSpeed: number) {
  const u = 2 * Math.min(t, 1 - t);
  const distance = .5 * u * u * (3 - middleSpeed + (middleSpeed - 2) * u);
  return t < .5 ? distance : 1 - distance;
}

// A stop can be taller than the viewport. Keep the part between top and bottom
// freely scrollable, and play the gap to the following stop on a single gesture.
interface Stop { top: number; bottom: number }

export function mountPlayback(anchors: HTMLElement[], header: HTMLElement, viewport: HTMLElement) {
  const [journey, ranking] = anchors;
  const deck = beats.length + 1;
  let frame = 0, settleTimer = 0;
  let wheelTime = -Infinity, wheelDirection = 0, wheelAmount = 0, consumed = false;
  let previousY = scrollY;
  let finger: { x: number; y: number; direction: number } | undefined;
  const events = new AbortController();
  const { signal } = events;

  function stops(): Stop[] {
    const h = viewport.clientHeight;
    const mast = header.offsetHeight;
    const y = scrollY;
    const tops = anchors.map(el => el.getBoundingClientRect().top + y - mast);
    const travel = tops[1] - h - tops[0];
    const start = [tops[0], ...beats.map(t => tops[0] + travel * t), ...tops.slice(1)];
    return start.map((top, i) => ({
      top, bottom: i < deck ? top : Math.max(top, i + 1 < start.length ?
        start[i + 1] - h : document.documentElement.scrollHeight - innerHeight),
    }));
  }

  const seek = (top: number) => window.scrollTo({ top, behavior: 'instant' });
  function cancel() {
    cancelAnimationFrame(frame);
    clearTimeout(settleTimer);
    frame = 0;
  }

  function play(to: number, index: number) {
    cancel();
    const from = scrollY;
    if (Math.abs(to - from) <= tolerance) return;
    const chapter = index >= deck;
    const duration = chapter ? timing.chapter : index === 1 ? timing.globe :
      index === 2 ? timing.filter : timing.split;
    const start = performance.now();
    // Use the native sticky rail as a shared playhead for the canvas, text and
    // navigation. Only elapsed time advances it, irrespective of wheel distance.
    function tick(now: number) {
      const t = Math.max(0, Math.min(1, (now - start) / duration));
      const eased = progressAt(t, chapter ? .68 : 1.04);
      seek(from + (to - from) * eased);
      frame = t < 1 ? requestAnimationFrame(tick) : 0;
    }
    frame = requestAnimationFrame(tick);
  }

  function atStop(route: Stop[]) {
    return route.findIndex(stop => scrollY >= stop.top - tolerance && scrollY <= stop.bottom + tolerance);
  }

  function reading(stop: Stop, direction: number) {
    // Absorb small layout overflows into the beginning of the next transition.
    if (stop.bottom - stop.top < Math.min(80, innerHeight * .12)) return false;
    return direction > 0 ? scrollY < stop.bottom - tolerance : scrollY > stop.top + tolerance;
  }

  function advance(direction: number, route: Stop[]) {
    if (frame) return;
    const here = atStop(route);
    if (here === deck) {
      const step = new CustomEvent('pulse:step', { detail: direction, cancelable: true });
      if (!ranking.dispatchEvent(step)) return;
    }
    // Also allow a keyboard or wheel gesture to finish a scrollbar drag.
    const right = route.findIndex(stop => stop.top > scrollY + tolerance);
    const next = here >= 0 ? here + direction : right < 0 ? route.length - 1 :
      right - (direction < 0 ? 1 : 0);
    const target = route[next];
    if (target) play(direction > 0 ? target.top : target.bottom, next + (direction < 0 ? 1 : 0));
  }

  function wheel(event: WheelEvent) {
    if (event.defaultPrevented || event.ctrlKey || event.metaKey || event.shiftKey ||
      Math.abs(event.deltaY) <= Math.abs(event.deltaX) || !event.cancelable) return;
    const delta = event.deltaY * (event.deltaMode === 1 ? 16 : event.deltaMode === 2 ? innerHeight : 1);
    const dir = Math.sign(delta);
    const now = performance.now();
    const sameGesture = dir === wheelDirection && now - wheelTime < 125;
    wheelTime = now;
    wheelDirection = dir;
    if (!sameGesture) { wheelAmount = 0; consumed = false; }
    if (frame || consumed) {
      event.preventDefault();
      consumed = true;
      return;
    }
    const route = stops();
    const current = route[atStop(route)];
    if (current && reading(current, dir)) {
      // Do not let a large wheel notch overshoot the bottom of a long report.
      const limit = dir > 0 ? current.bottom : current.top;
      if (Math.abs(delta) < Math.abs(limit - scrollY)) return;
      event.preventDefault();
      seek(limit);
      consumed = true;
      return;
    }
    event.preventDefault();
    wheelAmount += Math.abs(delta);
    if (wheelAmount < 5) return;
    consumed = true;
    advance(dir, route);
  }

  function key(event: KeyboardEvent) {
    if (event.defaultPrevented || event.altKey || event.metaKey || event.ctrlKey) return;
    const target = event.target as Element;
    if (target.closest('input,select,textarea,[contenteditable],[role=slider]') ||
      (event.key === ' ' && target.closest('button,summary,a'))) return;
    if (event.key === 'Home' || event.key === 'End') { cancel(); return; }
    const dir = event.key === ' ' ? (event.shiftKey ? -1 : 1)
      : ['ArrowDown', 'PageDown'].includes(event.key) ? 1
      : ['ArrowUp', 'PageUp'].includes(event.key) ? -1 : 0;
    if (!dir) return;
    const route = stops();
    const current = route[atStop(route)];
    if (!frame && current && reading(current, dir)) {
      const limit = dir > 0 ? current.bottom : current.top;
      const distance = event.key.startsWith('Arrow') ? 42 : viewport.clientHeight;
      if (Math.abs(limit - scrollY) > distance) return;
      event.preventDefault();
      seek(limit);
      return;
    }
    event.preventDefault();
    if (!event.repeat) advance(dir, route);
  }

  function startTouch(event: TouchEvent) {
    const touch = event.touches[0];
    finger = event.touches.length === 1 && !frame ?
      { x: touch.clientX, y: touch.clientY, direction: 0 } : undefined;
  }
  function moveTouch(event: TouchEvent) {
    if (event.touches.length !== 1 || !event.cancelable || event.defaultPrevented) return;
    if (frame) { event.preventDefault(); return; }
    if (!finger) return;
    const dx = finger.x - event.touches[0].clientX;
    const dy = finger.y - event.touches[0].clientY;
    if (!finger.direction) {
      if (Math.abs(dy) < Math.abs(dx)) { finger = undefined; return; }
      const route = stops();
      const current = route[atStop(route)];
      if (current && reading(current, Math.sign(dy))) { finger = undefined; return; }
      finger.direction = Math.sign(dy);
    }
    event.preventDefault();
  }
  function endTouch(event: TouchEvent) {
    if (finger?.direction && event.changedTouches.length) {
      const dy = finger.y - event.changedTouches[0].clientY;
      if (Math.abs(dy) >= 32) advance(Math.sign(dy), stops());
    }
    finger = undefined;
  }

  function link(event: MouseEvent) {
    if (event.defaultPrevented || event.button !== 0 || event.ctrlKey || event.altKey || event.metaKey || event.shiftKey) return;
    const a = (event.target as Element).closest<HTMLAnchorElement>('a[href^="#"]');
    if (!a) return;
    const chapter = anchors.findIndex(el => '#' + el.id === a.hash);
    const index = a.hash === '#flow' ? 1 : chapter > 0 ? chapter + beats.length : chapter;
    if (index < 0) return;
    event.preventDefault();
    const route = stops();
    const current = atStop(route);
    if (location.hash !== a.hash) history.pushState(null, '', a.hash);
    if (current >= 0 && Math.abs(index - current) === 1) {
      play(route[index].top, Math.max(index, current));
    } else {
      // Go straight to distant bookmarks without replaying intervening chapters.
      cancel();
      seek(route[index].top);
    }
  }

  function settleScroll() {
    const direction = Math.sign(scrollY - previousY);
    previousY = scrollY;
    if (frame) return;
    clearTimeout(settleTimer);
    settleTimer = window.setTimeout(() => {
      if (frame || finger) return;
      const route = stops();
      if (atStop(route) === -1) advance(direction || 1, route);
    }, 130);
  }

  window.addEventListener('wheel', wheel, { passive: false, signal });
  window.addEventListener('keydown', key, { signal });
  window.addEventListener('touchstart', startTouch, { passive: true, signal });
  window.addEventListener('touchmove', moveTouch, { passive: false, signal });
  window.addEventListener('touchend', endTouch, { signal });
  window.addEventListener('touchcancel', () => { finger = undefined; }, { signal });
  window.addEventListener('scroll', settleScroll, { passive: true, signal });
  window.addEventListener('popstate', cancel, { signal });
  window.addEventListener('click', link, { signal });
  journey.addEventListener('pulse:beat', event => {
    const index = (event as CustomEvent<number>).detail + 1;
    play(stops()[index].top, Math.max(2, index));
  }, { signal });
  return () => {
    cancel();
    events.abort();
  };
}
