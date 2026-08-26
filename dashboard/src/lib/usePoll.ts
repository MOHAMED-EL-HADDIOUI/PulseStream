// Polling hook: interval + manual retry + visibility gating.
// Background tabs pause their timers (no API hammering) and catch up on
// focus via an immediate refresh.

import { useEffect, useRef } from "react";

export function usePoll(load: () => Promise<void>, intervalMs: number): void {
  const loadRef = useRef(load);
  loadRef.current = load;

  useEffect(() => {
    let timer: ReturnType<typeof setInterval> | null = null;
    let cancelled = false;

    const start = () => {
      if (timer !== null || cancelled) return;
      timer = setInterval(() => void loadRef.current(), intervalMs);
    };
    const stop = () => {
      if (timer !== null) clearInterval(timer);
      timer = null;
    };
    const onVisibility = () => {
      if (document.hidden) {
        stop();
      } else {
        void loadRef.current(); // catch up on what we missed
        start();
      }
    };

    void loadRef.current();
    start();
    document.addEventListener("visibilitychange", onVisibility);
    return () => {
      cancelled = true;
      stop();
      document.removeEventListener("visibilitychange", onVisibility);
    };
  }, [intervalMs]);
}
