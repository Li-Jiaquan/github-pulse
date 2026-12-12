import { useEffect, useRef, useState } from 'react';

export interface SplitFlapNumberProps {
  value: number;
  variant?: 'hero' | 'kpi';
  className?: string;
  flashOnChange?: boolean;
}

interface FlipDigitProps {
  digit: string;
  variant: 'hero' | 'kpi';
  entranceDelayMs: number;
}

function FlipDigit({ digit, variant, entranceDelayMs }: FlipDigitProps) {
  const [state, setState] = useState<{
    prev: string;
    curr: string;
    animKey: number;
    isFlipping: boolean;
  }>({
    prev: digit,
    curr: digit,
    animKey: 0,
    isFlipping: false,
  });

  const currRef = useRef(digit);
  const timerRef = useRef<number | null>(null);
  const entranceRef = useRef<number | null>(null);

  // Subtle staggered 1-step mechanical entrance flip on first mount
  useEffect(() => {
    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    if (reduced) return;

    const prevSeed = String((Number(digit) + 9) % 10);
    entranceRef.current = window.setTimeout(() => {
      setState((s) => ({
        prev: prevSeed,
        curr: currRef.current,
        animKey: s.animKey + 1,
        isFlipping: true,
      }));
      timerRef.current = window.setTimeout(() => {
        setState((s) => ({ ...s, prev: s.curr, isFlipping: false }));
      }, 460);
    }, entranceDelayMs);

    return () => {
      if (entranceRef.current) window.clearTimeout(entranceRef.current);
      if (timerRef.current) window.clearTimeout(timerRef.current);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Flip only when this specific digit changes
  useEffect(() => {
    if (digit === currRef.current) return;
    const prevDigit = currRef.current;
    currRef.current = digit;

    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    if (reduced) {
      setState({ prev: digit, curr: digit, animKey: 0, isFlipping: false });
      return;
    }

    if (timerRef.current) window.clearTimeout(timerRef.current);

    setState((s) => ({
      prev: prevDigit,
      curr: digit,
      animKey: s.animKey + 1,
      isFlipping: true,
    }));

    timerRef.current = window.setTimeout(() => {
      setState((s) => ({ ...s, prev: s.curr, isFlipping: false }));
    }, 460);
  }, [digit]);

  const tileVariantClass = variant === 'hero' ? 'flip-tile--hero' : 'flip-tile--kpi';

  return (
    <span className={`flip-tile ${tileVariantClass}`} aria-hidden="true">
      {/* Static upper half: always shows the target/new digit */}
      <span className="flip-half flip-half--top">
        <span className="flip-glyph">{state.curr}</span>
      </span>

      {/* Static lower half: shows previous digit while folding, then new digit */}
      <span className="flip-half flip-half--bottom">
        <span className="flip-glyph">{state.isFlipping ? state.prev : state.curr}</span>
      </span>

      {/* Animated folding top flap (previous digit) + unfolding bottom flap (new digit) */}
      {state.isFlipping && (
        <>
          <span key={`top-${state.animKey}`} className="flip-half flip-half--top flip-flap-top">
            <span className="flip-glyph">{state.prev}</span>
          </span>
          <span
            key={`bot-${state.animKey}`}
            className="flip-half flip-half--bottom flip-flap-bottom"
          >
            <span className="flip-glyph">{state.curr}</span>
          </span>
        </>
      )}

      {/* Center mechanical hinge seam */}
      <span className="flip-seam" />
    </span>
  );
}

/**
 * 3D mechanical split-flap (翻牌) counter for Hero & KPI headline telemetry figures.
 */
export function SplitFlapNumber({
  value,
  variant = 'kpi',
  className = '',
  flashOnChange = false,
}: SplitFlapNumberProps) {
  const formatted = Math.round(value).toLocaleString('en-US');
  const chars = formatted.split('');
  const prevRef = useRef(value);
  const [flashKey, setFlashKey] = useState(0);

  useEffect(() => {
    if (flashOnChange && prevRef.current !== value) {
      setFlashKey((k) => k + 1);
      prevRef.current = value;
    }
  }, [value, flashOnChange]);

  return (
    <span
      key={flashOnChange ? `flap-${flashKey}` : undefined}
      className={`inline-flex items-center flex-nowrap tabular-nums ${
        variant === 'hero' ? 'gap-[3px]' : 'gap-[2px]'
      } ${className}`}
      aria-label={formatted}
    >
      {chars.map((ch, idx) => {
        const placeFromRight = chars.length - 1 - idx;
        if (ch < '0' || ch > '9') {
          return (
            <span
              key={`sep-${placeFromRight}`}
              className="inline-block mx-[0.04em] font-label opacity-55 leading-none"
              aria-hidden="true"
            >
              {ch}
            </span>
          );
        }
        return (
          <FlipDigit
            key={`digit-${placeFromRight}`}
            digit={ch}
            variant={variant}
            entranceDelayMs={Math.min(idx * 35, 240)}
          />
        );
      })}
    </span>
  );
}

// Keep backwards-compatible export name
export const OdometerNumber = SplitFlapNumber;

interface RollingNumberProps {
  value: number;
  decimals?: number;
  prefix?: string;
  suffix?: string;
  durationMs?: number;
  className?: string;
  formatLocale?: boolean;
}

function easeOutExpo(t: number): number {
  return t >= 1 ? 1 : 1 - Math.pow(2, -10 * t);
}

/**
 * Smooth rAF tweened number that animates on viewport entry AND whenever `value` updates.
 */
export function RollingNumber({
  value,
  decimals = 0,
  prefix = '',
  suffix = '',
  durationMs = 680,
  className = '',
  formatLocale = true,
}: RollingNumberProps) {
  const spanRef = useRef<HTMLSpanElement>(null);
  const [displayVal, setDisplayVal] = useState<number>(value);
  const currentRef = useRef<number>(value);
  const hasEnteredRef = useRef<boolean>(false);

  useEffect(() => {
    const el = spanRef.current;
    if (!el) return;

    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    if (reduced) {
      currentRef.current = value;
      setDisplayVal(value);
      return;
    }

    let rafId = 0;
    const animateTo = (from: number, to: number, dur: number) => {
      if (rafId) window.cancelAnimationFrame(rafId);
      const start = performance.now();
      const tick = (now: number) => {
        const p = Math.min(1, (now - start) / dur);
        const next = from + (to - from) * easeOutExpo(p);
        currentRef.current = next;
        setDisplayVal(next);
        if (p < 1) {
          rafId = window.requestAnimationFrame(tick);
        } else {
          currentRef.current = to;
          setDisplayVal(to);
        }
      };
      rafId = window.requestAnimationFrame(tick);
    };

    if (hasEnteredRef.current) {
      animateTo(currentRef.current, value, durationMs);
      return () => {
        if (rafId) window.cancelAnimationFrame(rafId);
      };
    }

    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((e) => e.isIntersecting)) {
          hasEnteredRef.current = true;
          animateTo(value * 0.65, value, durationMs);
          observer.disconnect();
        }
      },
      { threshold: 0.1 }
    );
    observer.observe(el);

    return () => {
      observer.disconnect();
      if (rafId) window.cancelAnimationFrame(rafId);
    };
  }, [value, durationMs]);

  const formatted =
    decimals > 0
      ? displayVal.toFixed(decimals)
      : formatLocale
        ? Math.round(displayVal).toLocaleString('en-US')
        : String(Math.round(displayVal));

  return (
    <span ref={spanRef} className={`tabular-nums ${className}`}>
      {prefix}
      {formatted}
      {suffix}
    </span>
  );
}
