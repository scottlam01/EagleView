import { useEffect, useRef } from 'react';
import type { RefObject } from 'react';
import { startSky } from './draw-sky';
import type { SkyControls } from './draw-sky';
import styles from './Sky.module.css';

interface SkyProps {
  logoRef: RefObject<HTMLDivElement | null>;
  isNight: boolean;
  isPlaying: boolean;
  hasReducedMotion: boolean;
  onUnavailable: () => void;
}

/**
 * Takes the logo's element, and whether it's night and the clouds should move. Shows the sky behind
 * the page. It tells the page when the browser can't draw it, or stops being able to, so the page can
 * hide the pause button.
 */
export function Sky({ logoRef, isNight, isPlaying, hasReducedMotion, onUnavailable }: SkyProps) {
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const skyRef = useRef<SkyControls | null>(null);
  // the first theme shows right away, and later changes fade
  const hasStarted = useRef(false);

  // start the sky when the page opens, and stop it when the visitor leaves
  useEffect(() => {
    if (!canvasRef.current || !logoRef.current) {
      return;
    }
    const sky = startSky(canvasRef.current, logoRef.current, onUnavailable);
    if (!sky) {
      onUnavailable();
      return;
    }
    skyRef.current = sky;
    hasStarted.current = false;

    return () => {
      sky.stop();
      skyRef.current = null;
    };
  }, [logoRef, onUnavailable]);

  // change between day and night. Visitors who turn off animations get the change at once
  useEffect(() => {
    skyRef.current?.setNight(isNight, hasReducedMotion || !hasStarted.current);
    hasStarted.current = true;
  }, [isNight, hasReducedMotion]);

  // move or pause the clouds
  useEffect(() => {
    skyRef.current?.setPlaying(isPlaying);
  }, [isPlaying]);

  return <canvas ref={canvasRef} className={styles.sky} aria-hidden="true" />;
}
