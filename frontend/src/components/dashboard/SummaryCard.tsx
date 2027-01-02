import Card from "../ui/Card";
import styles from "./SummaryCard.module.css";
import DataStatus from "./DataStatus";
import { type DashboardData } from "../../pages/Dashboard";

type SummaryCardProps = {
  dashboardData: DashboardData;
  occupation: string;
  area: string;
};

/**
 * Takes the dashboard's data and shows which occupation and metro the page is about, what the
 * work involves, and how old the data is.
 *
 * The names come from the API and not from the search boxes, so they are also right when
 * someone opens the page from a link.
 */
export default function SummaryCard({
  dashboardData,
}: SummaryCardProps) {

  return (
    <Card className={styles.summaryCard}>
      <div className={styles.title}>
        <h2>{dashboardData.cur_cbsa.occ_title}</h2>
      </div>
      <div className={styles.area}>
        <p>{dashboardData.cur_cbsa.area_title}</p>
      </div>
      <hr></hr>
      <div className={styles.definition}>
        <p>{dashboardData.cur_cbsa.occ_definition}</p>
      </div>
      <DataStatus />
    </Card> 
  );
}