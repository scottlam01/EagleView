import Card from "../ui/Card";
import styles from "./HighlightsCard.module.css";
import { type DashboardData } from "../../pages/Dashboard";
import { MISSING_WAGE_REASON } from "./missingWage";

type HighlightsCardProps = {
  dashboardData: DashboardData;
};

// formats money amounts, returns N/A if null
function formatCurrency(value: number | null): string {
  if (value === null) {
    return "N/A";
  }

  return value.toLocaleString("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 2,
  });
}

// formats numbers, returns N/A if null
function formatNumber(
  value: number | null,
  decimals: number = 0
): string {
  if (value === null) {
    return "N/A";
  }

  return value.toFixed(decimals);
}

/**
 * Takes the dashboard's data and shows the five main numbers for the chosen metro.
 *
 * They are the median salary, the salary adjusted for local prices, total jobs, jobs per 1,000
 * and the cost index, each with a line that explains it. When BLS hid the wage, the line says
 * why the salary is missing, so N/A doesn't look like a mistake.
 */
export default function HighlightsCard({
  dashboardData,
}: HighlightsCardProps){

  // without a median wage there is no adjusted salary either, so both explanations change
  const isWageMissing = dashboardData.cur_cbsa.a_median === null;

  return (
    <Card className={styles.highlightsCard}>

      <div className={styles.highlight}>
        <p className={styles.number}>{formatCurrency(dashboardData.cur_cbsa.a_median)}</p>
        <p className={styles.title}>Median Salary</p>
        <p className={styles.explanation}>
          {isWageMissing
            ? `BLS didn't publish a median wage here. ${MISSING_WAGE_REASON}`
            : "Typical annual salary for this occupation in this metro area."}
        </p>
      </div>

      <div className={styles.highlight}>
        <p className={styles.number}>{formatCurrency(dashboardData.cur_cbsa.real_salary)}</p>
        <p className={styles.title}>Real Salary</p>
        <p className={styles.explanation}>
          {isWageMissing
            ? "Unavailable without a median salary."
            : "Adjusted median salary based on local cost of living, calculated using the Cost Index."}
        </p>
      </div>

      <div className={styles.highlight}>
        <p className={styles.number}>{formatNumber(dashboardData.cur_cbsa.tot_emp)}</p>
        <p className={styles.title}>Total Employment</p>
        <p className={styles.explanation}>
          Total number of people employed in this occupation within this metro area.
        </p>
      </div>

      <div className={styles.highlight}>
        <p className={styles.number}>{formatNumber(dashboardData.cur_cbsa.jobs_1000, 2)}</p>
        <p className={styles.title}>Jobs per 1,000</p>
        <p className={styles.explanation}>
          Number of workers in this occupation per 1,000 jobs in the local economy. Higher values indicate greater concentration in the area.
        </p>
      </div>

      <div className={styles.highlight}>
        <p className={styles.number}>{formatNumber(dashboardData.cur_cbsa.rpp_all, 1)}</p>
        <p className={styles.title}>Cost Index</p>
        <p className={styles.explanation}>
          Local prices compared to the U.S. average. 100 is average; below 100 is lower, above 100 is higher.
        </p>
      </div>

    </Card>
  );

}