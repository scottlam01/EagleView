import { useCallback, useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import { useLocalStorage, useReducedMotion } from '@mantine/hooks';
import { IconMoon, IconPlayerPause, IconPlayerPlay, IconSun } from '@tabler/icons-react';
import logoLight from '../assets/logo-light.svg';
import logoDark from '../assets/logo-dark.svg';
import Footer from '../components/layout/Footer';
import Searchbar from '../components/search/Searchbar';
import { Sky } from '../components/sky/Sky';
import styles from './Home.module.css';

/**
 * Takes nothing, and shows the first page: the logo and search boxes over a moving sky. Visitors can
 * switch between light and dark, and pause the clouds. It also warns that the first search can be
 * slow, because the server goes to sleep when nobody uses it and takes time to start.
 */
export function Home() {
  const logoRef = useRef<HTMLDivElement>(null);

  // the theme is remembered for the next visit
  const [theme, setTheme] = useLocalStorage<'light' | 'dark'>({
    key: 'eagleview-theme',
    defaultValue: 'light',
    getInitialValueInEffect: false,
  });
  const isDark = theme === 'dark';

  // the clouds start still if the visitor turned off animations on their device. Once they use
  // the pause button, their choice there is used instead
  const hasReducedMotion = useReducedMotion(false, { getInitialValueInEffect: false });
  const [chosenPlaying, setChosenPlaying] = useState<boolean | null>(null);
  const isPlaying = chosenPlaying ?? !hasReducedMotion;

  // without a sky there's nothing to pause
  const [hasSky, setHasSky] = useState(true);
  const handleSkyUnavailable = useCallback(() => {
    setHasSky(false);
  }, []);

  return (
    <div className={styles.page} data-theme={theme} data-has-sky={hasSky}>
      {hasSky && (
        <Sky
          logoRef={logoRef}
          isNight={isDark}
          isPlaying={isPlaying}
          hasReducedMotion={hasReducedMotion}
          onUnavailable={handleSkyUnavailable}
        />
      )}

      {/* menu */}
      <nav className={styles.menu}>
        {hasSky && (
          <button
            type="button"
            className={styles.menuItem}
            onClick={() => {
              setChosenPlaying(!isPlaying);
            }}
          >
            {isPlaying ? <IconPlayerPause size={20} /> : <IconPlayerPlay size={20} />}
            {isPlaying ? 'Pause sky' : 'Play sky'}
          </button>
        )}

        {/* this button names the theme it switches to */}
        <button
          type="button"
          className={styles.menuItem}
          aria-label={isDark ? 'Light: switch to light mode' : 'Dark: switch to dark mode'}
          onClick={() => {
            setTheme(isDark ? 'light' : 'dark');
          }}
        >
          {isDark ? <IconSun size={20} /> : <IconMoon size={20} />}
          {isDark ? 'Light' : 'Dark'}
        </button>

        <Link to="/methodology" className={styles.menuItem}>Methodology</Link>
      </nav>

      <main className={styles.hero}>
        {/* both logos are always here, so one can fade into the other */}
        <div ref={logoRef} className={styles.logo}>
          <img src={logoLight} className={styles.logoLight} alt="EagleView" />
          <img src={logoDark} className={styles.logoDark} alt="" />
        </div>

        <h1 className={styles.tagline}>
          Compare pay, demand and cost of living across U.S. metros
        </h1>

        <Searchbar isLarge />

        <p className={styles.searchNote}>
          Type a full state name to see every metro in that state. The first search can take up to
          a minute while the server wakes up.
        </p>
      </main>

      <Footer isClear />
    </div>
  );
}
