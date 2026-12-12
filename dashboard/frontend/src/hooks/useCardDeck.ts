import { useLayoutEffect, useRef, useState } from 'react';
import { motionQuery } from '../lib/storyPlayback';

export const cardTiming = { draw: 900, flip: 760 };

type Deck = { order: string[]; drawing: boolean; pending?: string };

function lift(order: string[], id: string, animate: boolean): Deck {
  // Rank is a label. Only the selected repository changes its place in the pile.
  return { order: [id, ...order.filter(item => item !== id)], drawing: animate };
}

export function useCardDeck(ids: string[]) {
  const section = useRef<HTMLElement>(null);
  const stage = useRef<HTMLDivElement>(null);
  const [manual, setManual] = useState(() => !matchMedia(motionQuery).matches);
  const [entered, setEntered] = useState(false);
  const [deck, setDeck] = useState<Deck>(() => ({ order: ids, drawing: false }));
  const idsKey = ids.join('|');

  useLayoutEffect(() => {
    setDeck(state => {
      if (!ids.length) return { order: [], drawing: false };
      const top = state.order[0];
      if (top && ids.includes(top)) {
        return { order: [top, ...ids.filter(item => item !== top)], drawing: false };
      }
      return { order: ids, drawing: false };
    });
  }, [idsKey]);

  const { order, drawing } = deck;
  const rawIndex = order.length ? ids.indexOf(order[0]) : 0;
  const index = rawIndex >= 0 ? rawIndex : 0;

  function select(next: number) {
    const id = ids[next];
    if (!id) return;
    const animate = entered && !matchMedia('(prefers-reduced-motion: reduce)').matches;
    setDeck(state => {
      // During a draw retain only the last intent, never a queue of intermediate ranks.
      if (state.drawing && animate) return { ...state, pending: id };
      return state.order[0] === id ? state : lift(state.order, id, animate);
    });
  }

  function settle() {
    setDeck(state => {
      if (!state.drawing) return state;
      const { pending, order } = state;
      if (pending && pending !== order[0]) return lift(order, pending, true);
      return { order, drawing: false };
    });
  }

  useLayoutEffect(() => {
    const media = matchMedia(motionQuery);
    const update = () => setManual(!media.matches);
    const observer = new IntersectionObserver(([entry]) => setEntered(entry.isIntersecting),
      { rootMargin: '12px 0px' });
    observer.observe(stage.current!);
    media.addEventListener('change', update);
    return () => {
      observer.disconnect();
      media.removeEventListener('change', update);
    };
  }, []);

  useLayoutEffect(() => {
    if (!drawing) return;
    // A hidden pile (e.g. the compact list) can cancel CSS animationend.
    const timer = window.setTimeout(settle, entered ? cardTiming.draw + 300 : 0);
    return () => clearTimeout(timer);
  }, [drawing, order, entered]);

  useLayoutEffect(() => {
    const track = section.current!;
    const step = (event: Event) => {
      if (stage.current?.classList.contains('show-index')) return;
      const next = index + (event as CustomEvent<number>).detail;
      if (!drawing && !ids[next]) return;
      event.preventDefault();
      if (!drawing) select(next);
    };
    track.addEventListener('pulse:step', step);
    return () => track.removeEventListener('pulse:step', step);
  });

  return { section, stage, manual, entered, index, order, drawing, select, settle };
}
