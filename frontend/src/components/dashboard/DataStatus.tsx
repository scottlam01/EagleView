import styles from "./DataStatus.module.css";
import { useEffect, useState } from "react";
import { IconCalendar } from '@tabler/icons-react';
import { captureException } from '@sentry/react';

const API_URL = import.meta.env.VITE_API_URL;

// every value is null when the database has no update on record
type Status = {
  wage_release: string | null;
  price_year: number | null;
  updated_at: string | null;
};

// turns a release such as 2025-05 into May 2025
function formatRelease(release: string): string {
  // JavaScript reads a date without a time as UTC, so it has to be shown in UTC too
  return new Date(release).toLocaleDateString("en-US", {
    month: "long",
    year: "numeric",
    timeZone: "UTC",
  });
}

// turns the time of an update into a date where the visitor is, such as Dec 31, 2026
function formatUpdate(time: string): string {
  return new Date(time).toLocaleDateString("en-US", { dateStyle: "medium" });
}

/**
 * Takes nothing, and asks the API how old the data is once the dashboard is on screen.
 *
 * Shows the wage release, the price year and the date of the last update in one line, so
 * visitors can judge how current the numbers are. It makes its own request so that a slow or
 * failed answer can't hold up the scores. Without an answer it shows nothing.
 */
export default function DataStatus() {

  const [status, setStatus] = useState<Status | null>(null);

  // ask once, when the line first appears
  useEffect(() => {
    // turns false when the user leaves the dashboard
    let isCurrent = true;

    async function fetchStatus() {
      try {
        const response = await fetch(`${API_URL}/data_status`);

        // treat an error answer like a failed request
        if (!response.ok) {
          throw new Error(`Data status request failed with status ${response.status}`);
        }

        const data = await response.json();

        if (isCurrent) setStatus(data);
      } catch (error) {
        // report the problem without showing it, because the dashboard still works
        console.error(error);
        captureException(error);
      }
    }

    fetchStatus();

    return () => {
      isCurrent = false;
    };
  }, []);

  // leaves out any value that is missing
  const parts = [
    status?.wage_release && `Wages: ${formatRelease(status.wage_release)}`,
    status?.price_year && `Prices: ${status.price_year}`,
    status?.updated_at && `Updated ${formatUpdate(status.updated_at)}`,
  ].filter(Boolean) as string[];

  // show nothing when there is nothing to say
  if (parts.length === 0) {
    return null;
  }

  return (
    <div className={styles.dataStatus}>
      <IconCalendar className={styles.icon} size={16} aria-hidden />
      <p>
        {/* the line only wraps between values, so a date stays in one piece */}
        {parts.map((part) => part.replaceAll(" ", "\u00a0")).join(" · ")}
      </p>
    </div>
  );
}
