import { useEffect, useRef, useState } from 'react';

export interface ScrollNarrativeState {
  globalProgress: number; // 0..1
  activeChapter: number; // 0..4
  signalBeat: number; // 0 | 1 | 2
  momentumProgress: number; // 0..1 monotonic draw progress for Chapter 04
  heroProgress: number; // 0..1 scroll exit progress for Chapter 00
  reducedMotion: boolean;
}

const CHAPTER_IDS = ['chapter-00', 'chapter-01', 'chapter-02', 'chapter-03', 'chapter-04'];
const BEAT_IDS = ['signal-beat-0', 'signal-beat-1', 'signal-beat-2'];

export function useScrollNarrative() {
  const [reducedMotion, setReducedMotion] = useState(false);
  const [state, setState] = useState<ScrollNarrativeState>({
    globalProgress: 0,
    activeChapter: 0,
    signalBeat: 0,
    momentumProgress: 0,
    heroProgress: 0,
    reducedMotion: false,
  });

  // Mutable ref for zero-re-render consumption inside Three.js / p5.js animation loops
  const liveRef = useRef<ScrollNarrativeState>(state);
  const maxMomentumRef = useRef(0);

  useEffect(() => {
    const mq = window.matchMedia('(prefers-reduced-motion: reduce)');
    const applyMq = () => {
      const rm = mq.matches;
      setReducedMotion(rm);
      if (rm) {
        maxMomentumRef.current = 1;
      }
    };
    applyMq();
    mq.addEventListener('change', applyMq);
    return () => mq.removeEventListener('change', applyMq);
  }, []);

  useEffect(() => {
    let rafId = 0;
    let ticking = false;

    const compute = () => {
      ticking = false;
      const scrollY = window.scrollY || document.documentElement.scrollTop || 0;
      const docHeight = Math.max(1, document.documentElement.scrollHeight - window.innerHeight);
      const globalProgress = Math.min(1, Math.max(0, scrollY / docHeight));

      const vh = window.innerHeight || 900;
      const anchorY = vh * 0.36;

      // Active chapter
      let activeChapter = 0;
      for (let i = 0; i < CHAPTER_IDS.length; i++) {
        const el = document.getElementById(CHAPTER_IDS[i]);
        if (!el) continue;
        const rect = el.getBoundingClientRect();
        if (rect.top <= anchorY) {
          activeChapter = i;
        }
      }

      // Hero local exit progress
      const heroEl = document.getElementById('chapter-00');
      let heroProgress = 0;
      if (heroEl) {
        const rect = heroEl.getBoundingClientRect();
        heroProgress = Math.min(1, Math.max(0, -rect.top / Math.max(1, rect.height * 0.85)));
      }

      // Chapter 02 3-beat progression
      let signalBeat = 0;
      const beatAnchor = vh * 0.48;
      for (let i = 0; i < BEAT_IDS.length; i++) {
        const beatEl = document.getElementById(BEAT_IDS[i]);
        if (!beatEl) continue;
        const rect = beatEl.getBoundingClientRect();
        if (rect.top <= beatAnchor) {
          signalBeat = i;
        }
      }

      // Chapter 04 scroll-scrubbed draw progress (monotonic so it never erases once drawn)
      const ch4 = document.getElementById('chapter-04');
      let momentumProgress = reducedMotion ? 1 : maxMomentumRef.current;
      if (ch4 && !reducedMotion) {
        const rect = ch4.getBoundingClientRect();
        const raw = (vh * 0.88 - rect.top) / Math.max(1, vh * 0.58);
        const clamped = Math.min(1, Math.max(0, raw));
        if (clamped > maxMomentumRef.current) {
          maxMomentumRef.current = clamped;
        }
        momentumProgress = maxMomentumRef.current;
      }

      const next: ScrollNarrativeState = {
        globalProgress,
        activeChapter,
        signalBeat,
        momentumProgress,
        heroProgress,
        reducedMotion,
      };
      liveRef.current = next;

      setState((prev) => {
        if (
          Math.abs(prev.globalProgress - next.globalProgress) < 0.002 &&
          prev.activeChapter === next.activeChapter &&
          prev.signalBeat === next.signalBeat &&
          Math.abs(prev.momentumProgress - next.momentumProgress) < 0.008 &&
          Math.abs(prev.heroProgress - next.heroProgress) < 0.01 &&
          prev.reducedMotion === next.reducedMotion
        ) {
          return prev;
        }
        return next;
      });
    };

    const onScroll = () => {
      if (!ticking) {
        ticking = true;
        rafId = window.requestAnimationFrame(compute);
      }
    };

    compute();
    window.addEventListener('scroll', onScroll, { passive: true });
    window.addEventListener('resize', onScroll, { passive: true });
    return () => {
      window.removeEventListener('scroll', onScroll);
      window.removeEventListener('resize', onScroll);
      if (rafId) window.cancelAnimationFrame(rafId);
    };
  }, [reducedMotion]);

  return { state, liveRef };
}
