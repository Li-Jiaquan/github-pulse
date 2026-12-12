import { useEffect, useRef, useState } from 'react';

/** Trigger the plot's entrance only once, never while the chapter is still off screen. */
export function useRevealed<T extends HTMLElement>() {
  const ref = useRef<T>(null);
  const [revealed, setRevealed] = useState(false);

  useEffect(() => {
    const observer = new IntersectionObserver(([entry]) => {
      if (entry.isIntersecting) {
        setRevealed(true);
        observer.disconnect();
      }
    }, { threshold: 0.16 });
    observer.observe(ref.current!);
    return () => observer.disconnect();
  }, []);

  return { ref, revealed };
}
