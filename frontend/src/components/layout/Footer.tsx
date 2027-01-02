import styles from './Footer.module.css';

interface FooterProps {
  isClear?: boolean;
}

/**
 * Shows the bottom of every page: which data the site uses, and who built it. isClear drops the
 * white background and the line, so the home page's sky shows through.
 * The years in the data note are typed in by hand, so they need an update with each new release.
 */
export default function Footer ({ isClear = false }: FooterProps) {
  return (
    <div className={isClear ? styles.clear : undefined}>
      {/* line break */}
      {!isClear && <hr className = {styles.greyLine}></hr>}

      <div className={styles.dataDisclaimer}>
        Data note: Analysis is based on May 2025 BLS wages and 2025 BEA prices and may not reflect current market conditions.
      </div>

      {/* footer */}
      <footer className = {styles.footer}>
          <div className = {styles.text}>
            © 2026 EagleView | Built by Scott Lam | <a href="https://github.com/scottlam01" target="_blank">GitHub</a>
          </div>
      </footer>
    </div>
  )
}