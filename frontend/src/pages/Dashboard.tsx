import Footer from '../components/layout/Footer';
import Header from '../components/layout/Header';
import styles from './Dashboard.module.css';
import SummaryCard from '../components/dashboard/SummaryCard';
import { useParams, useLocation } from "react-router-dom";
import { useEffect, useState } from 'react';
import HighlightsCard from '../components/dashboard/HighlightsCard';
import ScoreCard from '../components/dashboard/ScoreCard';
import PlotlyCard from '../components/dashboard/PlotlyCard';
import MarketDetailsCard from '../components/dashboard/MarketDetailsCard';
import ScoreRingsCard from '../components/dashboard/ScoreRingsCard';
import MessageCard from '../components/dashboard/MessageCard';
import { Loader, Center } from '@mantine/core';
import { captureException } from '@sentry/react';

const API_URL = import.meta.env.VITE_API_URL;

// everything the API sends for one dashboard. A number is null when BLS or BEA has no value for
// it, even where the type below only says number
export type DashboardData = {
  cur_cbsa: CurCbsa;
  scores: Scores;
  all_cbsa: AllCbsa[];
};

// the chosen metro's own numbers
export type CurCbsa = {
  cbsa_code: number;
  occ_code: string;
  occ_title: string;
  occ_definition: string;
  area_title: string;
  tot_emp: number;
  jobs_1000: number;
  loc_quotient: number;

  h_median: number;
  a_pct25: number;
  a_median: number;
  a_pct75: number;

  real_salary: number | null;

  rpp_all: number;
  rpp_housing: number;
};

// the chosen metro's scores, and how many percent of metros score lower
export type Scores = {
  demand_score: number;
  demand_percentile: number;

  salary_score: number;
  salary_percentile: number;

  cost_score: number;
  cost_percentile: number;

  opportunity_score: number;
  opportunity_percentile: number;
};

// one metro in the list of all of them, for the chart and the rankings
  export type AllCbsa = {
    cbsa_code: number;
    area_title: string;
    prim_state: string;

    demand: {
      tot_emp: number;
      jobs_1000: number;
      loc_quotient: number;
    };

    salary: {
      a_median: number;
      a_pct25: number;
      a_pct75: number;
    };

    cost: {
      rpp_all: number;
      rpp_housing: number;
    };

    demand_score: number;
    salary_score: number;
    cost_score: number;
    opportunity_score: number;

    demand_percentile: number;
    salary_percentile: number;
    cost_percentile: number;
    opportunity_percentile: number;
  };

/**
 * Takes the metro and the occupation from the page's address, and asks the API for their data.
 *
 * Shows the whole dashboard: the scores, the main numbers, the rankings, the chart and the
 * details. It loads everything once and hands it to each card, so all the cards agree. While it
 * waits it shows a loading screen, and when there is nothing to show it says why.
 */
export function Dashboard() {

  const [dashboardData, setDashboardData] = useState<DashboardData | null>(null);

  // get the names the visitor searched for, which are empty when the page is opened from a link
  const location = useLocation();
  const { occupation, area } = location.state ?? {
    occupation: "",
    area: "",
  };

  // get the metro and occupation codes from the address
  const { cbsa_code, occ_code } = useParams<{
    cbsa_code: string;
    occ_code: string;
  }>();

  // why the last request has no dashboard to show, and which page it was for
  const [problem, setProblem] = useState<{
    page: string;
    type: "missing" | "failed";
  } | null>(null);
  const page = `${occ_code}/${cbsa_code}`;

  // load the data again each time the address changes to another metro or occupation
  useEffect(() => {
  // turns false when the user moves on, so a late response can't replace the new page
  let isCurrent = true;

  async function fetchDashboard() {

      try {
        const response = await fetch(`${API_URL}/dashboard/${page}`);

        // 404 means the pair has no record, 422 means the metro code isn't a number
        if (response.status === 404 || response.status === 422) {
          if (isCurrent) setProblem({ page, type: "missing" });
          return;
        }

        // any other error answer counts as a failed request
        if (!response.ok) {
          throw new Error(`Dashboard request failed with status ${response.status}`);
        }

        const data = await response.json();

        // show the new data, and clear the message from an earlier page
        if (isCurrent) {
          setDashboardData(data);
          setProblem(null);
        }
      } catch (error) {
        // report the problem, and tell the visitor the page couldn't load
        console.error(error);
        captureException(error);
        if (isCurrent) setProblem({ page, type: "failed" });
      }
    }

    fetchDashboard();

    return () => {
      isCurrent = false;
    };

  }, [page]);

  // message when there is no dashboard to show for this page
  if (problem?.page === page) {
    return (
      <div className={styles.page}>
        <Header />
        <div className={styles.message}>
          {problem.type === "missing" ? (
            <MessageCard
              title="No data for this metro and occupation"
              text="The BLS data has no record of this occupation in this metro area. Try another metro or occupation."
            />
          ) : (
            <MessageCard
              title="The dashboard couldn't load"
              text="Something went wrong while getting the data. Refresh the page to try again."
            />
          )}
        </div>
        <Footer />
      </div>
    );
  }

  // loading screen while dashboard data is being fetched
  if (!dashboardData) {
  return (
    <Center h="100vh">
      <Loader
        color="#2563EB"
        type="bars"
        size="lg"
      />
    </Center>
  );
}

  console.log(dashboardData);

  // give every card the same data
  return (
    <div className={styles.page}>

      <Header />

      <div className={styles.dashboard}>

        <div className={styles.scoreRingsCardContainer}>
          <ScoreRingsCard dashboardData={dashboardData}></ScoreRingsCard>
        </div>

        <div className={styles.summaryCardContainer}>
          <SummaryCard
          dashboardData={dashboardData}
          occupation={occupation}
          area={area}/>
        </div>

        <div className={styles.highlightsCardContainer}>
          <HighlightsCard dashboardData={dashboardData}></HighlightsCard>
        </div>

        <div className={styles.scoreCardContainer}>
          <ScoreCard dashboardData={dashboardData}></ScoreCard>
        </div>
        
        <div className={styles.plotlyCardContainer}>
          <PlotlyCard dashboardData={dashboardData}></PlotlyCard>
        </div>
        
        <div className={styles.marketDetailsCardContainer}>
          <MarketDetailsCard dashboardData={dashboardData}></MarketDetailsCard>
        </div>
        
        
      </div>
    
      {/* Footer */}
      <Footer />
    </div>
  )
}