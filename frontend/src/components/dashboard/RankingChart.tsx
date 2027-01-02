import { type DashboardData} from "../../pages/Dashboard";
import { useState } from 'react';
import { IconChevronDown, IconChevronUp, IconSearch, IconSelector } from '@tabler/icons-react';
import {
  Center,
  Group,
  ScrollArea,
  Table,
  Text,
  TextInput,
  UnstyledButton,
} from '@mantine/core';
import classes from './RankingChart.module.css';

type RankingChartProps = {
  dashboardData: DashboardData;
  scoreType: 
  | "demand_score"
  | "salary_score"
  | "cost_score";
};

interface RowData {
  rank: number;
  cbsa_code: number;
  cbsa: string;
  score: number;
}

interface ThProps {
  children: React.ReactNode;
  reversed: boolean;
  sorted: boolean;
  onSort: () => void;
  style?: React.CSSProperties;
}

// a column heading that sorts the table when clicked. Its arrow shows the current order
function Th({ children, reversed, sorted, onSort, style }: ThProps) {
  const Icon = sorted ? (reversed ? IconChevronUp : IconChevronDown) : IconSelector;
  return (
    <Table.Th className={classes.th} style={style}>
      <UnstyledButton onClick={onSort} className={classes.control}>
        <Group justify="space-between" wrap="nowrap">
          <Text fw={500} fz="sm">
            {children}
          </Text>
          <Center className={classes.icon}>
            <Icon size={16} stroke={1.5} />
          </Center>
        </Group>
      </UnstyledButton>
    </Table.Th>
  );
}

// returns the rows whose metro name has the search text in it, in capitals or not
function filterData(data: RowData[], search: string) {
  const query = search.toLowerCase().trim();
  return data.filter((item) =>
    item.cbsa.toLowerCase().includes(query)
  );
}

// returns the rows sorted by the chosen column, and then only the ones that match the search
function sortData(
  data: RowData[],
  payload: {
    sortBy: keyof RowData | null;
    reversed: boolean;
    search: string;
  }
) {
  const { sortBy } = payload;

  // keep the order from best to worst until a visitor picks a column
  if (!sortBy) {
    return filterData(data, payload.search);
  }

  // sort a copy, because sorting changes the list it is given
  return filterData(
    [...data].sort((a, b) => {
      const aValue = a[sortBy];
      const bValue = b[sortBy];

      // Sort numbers numerically.
      if (typeof aValue === 'number' && typeof bValue === 'number') {
        return payload.reversed
          ? bValue - aValue
          : aValue - bValue;
      }

      // Sort strings alphabetically.
      if (typeof aValue === 'string' && typeof bValue === 'string') {
        return payload.reversed
          ? bValue.localeCompare(aValue)
          : aValue.localeCompare(bValue);
      }

      return 0;
    }),
    payload.search
  );
}

/**
 * Takes the dashboard's data and the score to rank by, and shows a table of every metro that
 * has that score, from best to worst.
 *
 * The chosen metro's row is highlighted, so visitors can see where it stands and which metros
 * beat it. They can search by metro name and sort by any column.
 */
export default function RankingChart(
  {dashboardData, 
    scoreType,
  }: RankingChartProps) {

  const [search, setSearch] = useState('');
  const [sortBy, setSortBy] = useState<keyof RowData | null>(null);
  const [reverseSortDirection, setReverseSortDirection] = useState(false);

  // leave out metros without this score, put the rest from best to worst, and number them
  const data: RowData[] = dashboardData.all_cbsa
    .filter((cbsa) => cbsa[scoreType] !== null)
    .sort((a, b) => b[scoreType] - a[scoreType])
    .map((cbsa, index) => ({
      rank: index + 1,
      cbsa_code: cbsa.cbsa_code,
      cbsa: `${cbsa.area_title}`,
      score: cbsa[scoreType],
    }));

  // worked out on every render so the rows always match the current occupation
  const sortedData = sortData(data, { sortBy, reversed: reverseSortDirection, search });

  // sorts by the clicked column, or turns the order around when it is clicked again
  const setSorting = (field: keyof RowData) => {
    const reversed = field === sortBy ? !reverseSortDirection : false;
    setReverseSortDirection(reversed);
    setSortBy(field);
  };
  
  // keeps the search text as the visitor types
  const handleSearchChange = (event: React.ChangeEvent<HTMLInputElement>) => {
    setSearch(event.currentTarget.value);
  };

  // make a table row for each metro. The id lets the "Find My Area" button scroll to the
  // chosen one
  const rows = sortedData.map((row) => (
    <Table.Tr 
    key={row.cbsa_code}
    id={row.cbsa_code === dashboardData.cur_cbsa.cbsa_code ? 'current-cbsa' : undefined}
    style={{
      backgroundColor: row.cbsa_code === dashboardData.cur_cbsa.cbsa_code ? '#fef3c7' : 'transparent',
    }}>
      <Table.Td>{row.rank}</Table.Td>
      <Table.Td>{row.cbsa}</Table.Td>
      <Table.Td>{row.score}</Table.Td>
    </Table.Tr>
  ));
  
  return (
    <ScrollArea>
      <TextInput
        placeholder="Search by CBSA"
        mb="md"
        leftSection={<IconSearch size={16} stroke={1.5} />}
        value={search}
        onChange={handleSearchChange}
      />
      <Table horizontalSpacing="md" verticalSpacing="xs" miw={200} layout="fixed">
        <Table.Tbody>
          <Table.Tr>
            <Th
              sorted={sortBy === 'rank'}
              reversed={reverseSortDirection}
              onSort={() => setSorting('rank')}
              style={{ width: '20%' }}
            >
              Rank
            </Th>
            <Th
              sorted={sortBy === 'cbsa'}
              reversed={reverseSortDirection}
              onSort={() => setSorting('cbsa')}
              style={{ width: '60%' }}
            >
              CBSA
            </Th>
            <Th
              sorted={sortBy === 'score'}
              reversed={reverseSortDirection}
              onSort={() => setSorting('score')}
              style={{ width: '20%' }}
            >
              Score
            </Th>
          </Table.Tr>
        </Table.Tbody>
        <Table.Tbody>
          {rows.length > 0 ? (
            rows
          ) : (
            <Table.Tr>
              <Table.Td colSpan={3}>
                <Text fw={500} ta="center">
                  Nothing found
                </Text>
              </Table.Td>
            </Table.Tr>
          )}
        </Table.Tbody>
      </Table>
    </ScrollArea>
  );
}
