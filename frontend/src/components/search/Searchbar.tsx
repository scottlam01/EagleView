import { useState, useRef, useEffect, useCallback, useId } from 'react';
import type { MouseEvent as ReactMouseEvent, ReactNode } from 'react';
import { flushSync } from 'react-dom';
import { useNavigate } from "react-router-dom";
import styles from './Searchbar.module.css';
import { toast } from "sonner";
import { AnimatePresence, motion } from "motion/react";
import { TextInput, ActionIcon } from '@mantine/core';

import { IconBriefcase, IconMapPin, IconSearch, IconX } from '@tabler/icons-react';

// example searches shown while the inputs are empty
const idleOccupations = [
  "Disc Jockeys, Except Radio",
  "Broadcast Announcers and Radio Disc Jockeys",
  "Customer Service Representatives",
  "Teaching Assistants, Except Postsecondary",
  "Inspectors, Testers, Sorters, Samplers, and Weighers",
  "Library Assistants, Clerical",
  "Etchers and Engravers",
  "Materials Engineers",
  "Funeral Home Managers",
  "Locksmiths and Safe Repairers",
  "Human Resources Specialists",
  "Operating Engineers and Other Construction Equipment Operators",
  "Dermatologists",
  "Actuaries",
  "Parts Salespersons",
  "Lawyers",
  "Judges, Magistrate Judges, and Magistrates",
  "Tile and Stone Setters",
  "Chemical Plant and System Operators",
  "Automotive and Watercraft Service Attendants",
  "General Internal Medicine Physicians",
  "Anesthesiologists",
  "Education Teachers, Postsecondary",
  "Production, Planning, and Expediting Clerks",
  "First-Line Supervisors of Security Workers",
  "Sailors and Marine Oilers",
  "Helpers--Electricians",
  "First-Line Supervisors of Personal Service Workers",
  "Receptionists and Information Clerks",
  "Wellhead Pumpers",
  "Arbitrators, Mediators, and Conciliators",
  "Building Cleaning Workers, All Other",
  "Materials Scientists",
  "Petroleum Pump System Operators, Refinery Operators, and Gaugers",
  "Insulation Workers, Floor, Ceiling, and Wall",
  "Microbiologists",
  "Nurse Anesthetists",
  "Child, Family, and School Social Workers",
  "Producers and Directors",
  "Family Medicine Physicians",
  "Security and Fire Alarm Systems Installers",
  "Environmental Scientists and Specialists, Including Health",
  "Butchers and Meat Cutters",
  "Helpers, Construction Trades, All Other",
  "Semiconductor Processing Technicians",
  "Multiple Machine Tool Setters, Operators, and Tenders, Metal and Plastic",
  "Genetic Counselors",
  "Tax Preparers",
  "Gambling Surveillance Officers and Gambling Investigators",
  "Teachers and Instructors, All Other",
  "Heavy and Tractor-Trailer Truck Drivers",
  "Bus Drivers, Transit and Intercity",
  "Painting, Coating, and Decorating Workers",
  "Advertising Sales Agents",
  "Graders and Sorters, Agricultural Products",
  "Patternmakers, Metal and Plastic",
  "Aircraft Structure, Surfaces, Rigging, and Systems Assemblers",
  "Law Teachers, Postsecondary",
  "Food Processing Workers, All Other",
  "Recreational Vehicle Service Technicians",
  "Public Relations Managers",
  "Animal Trainers",
  "Credit Analysts",
  "Healthcare Practitioners and Technical Workers, All Other",
  "Pressers, Textile, Garment, and Related Materials",
  "Geographers",
  "Hosts and Hostesses, Restaurant, Lounge, and Coffee Shop",
  "Plating Machine Setters, Operators, and Tenders, Metal and Plastic",
  "Sales Representatives, Wholesale and Manufacturing, Technical and Scientific Products",
  "Textile Cutting Machine Setters, Operators, and Tenders",
  "Radiation Therapists",
  "Human Resources Managers",
  "Physics Teachers, Postsecondary",
  "Skincare Specialists",
  "Diagnostic Medical Sonographers",
  "Athletic Trainers",
  "Boilermakers",
  "Special Effects Artists and Animators",
  "Food Servers, Nonrestaurant",
  "Office Machine Operators, Except Computer",
  "Merchandise Displayers and Window Trimmers",
  "Set and Exhibit Designers",
  "Electrical and Electronics Installers and Repairers, Transportation Equipment",
  "Pharmacy Aides",
  "Dishwashers",
  "Environmental Science and Protection Technicians, Including Health",
  "Mail Clerks and Mail Machine Operators, Except Postal Service",
  "Animal Breeders",
  "Helpers--Production Workers",
  "Food Science Technicians",
  "Pipelayers",
  "Software Quality Assurance Analysts and Testers",
  "School Bus Monitors",
  "Farmworkers, Farm, Ranch, and Aquacultural Animals",
  "Gambling Cage Workers",
  "Special Education Teachers, Middle School",
  "Barbers",
  "Licensed Practical and Licensed Vocational Nurses",
  "Paralegals and Legal Assistants",
  "Anthropologists and Archeologists"
]

const idleAreas =[
  "Aguadilla, PR",
  "San Jose-Sunnyvale-Santa Clara, CA",
  "New Orleans-Metairie, LA",
  "Rochester, MN",
  "Jackson, MI",
  "Terre Haute, IN",
  "Pittsfield, MA",
  "Dalton, GA",
  "Albuquerque, NM",
  "College Station-Bryan, TX",
  "Lake Charles, LA",
  "Evansville, IN",
  "Montgomery, AL",
  "Mankato, MN",
  "Manchester-Nashua, NH",
  "Gulfport-Biloxi, MS",
  "Williamsport, PA",
  "Charleston, WV",
  "Gainesville, FL",
  "Muskegon-Norton Shores, MI",
  "Morgantown, WV",
  "Baton Rouge, LA",
  "Auburn-Opelika, AL",
  "Urban Honolulu, HI",
  "Odessa, TX",
  "Mansfield, OH",
  "Yuma, AZ",
  "Springfield, IL",
  "Milwaukee-Waukesha, WI",
  "Roanoke, VA",
  "Columbia, SC",
  "Wheeling, WV-OH",
  "Chicago-Naperville-Elgin, IL-IN",
  "Lebanon, PA",
  "Springfield, MA",
  "Dallas-Fort Worth-Arlington, TX",
  "Morristown, TN",
  "Niles, MI",
  "Bridgeport-Stamford-Danbury, CT",
  "Guayama, PR",
  "Barnstable Town, MA",
  "Corpus Christi, TX",
  "Worcester, MA",
  "Bloomington, IL",
  "Anchorage, AK",
  "Oxnard-Thousand Oaks-Ventura, CA",
  "Allentown-Bethlehem-Easton, PA-NJ",
  "Gainesville, GA",
  "Burlington, NC",
  "Yakima, WA",
  "Lexington-Fayette, KY",
  "Decatur, IL",
  "Florence, SC",
  "Sioux City, IA-NE-SD",
  "Grants Pass, OR",
  "Champaign-Urbana, IL",
  "Bismarck, ND",
  "New York-Newark-Jersey City, NY-NJ",
  "Salisbury, MD",
  "Tulsa, OK",
  "Lawrence, KS",
  "Macon-Bibb County, GA",
  "Santa Fe, NM",
  "Flagstaff, AZ",
  "Salem, OR",
  "Cleveland, TN",
  "Pittsburgh, PA",
  "Rockford, IL",
  "Bay City, MI",
  "Providence-Warwick, RI-MA",
  "Tucson, AZ",
  "Columbus, OH",
  "Lawton, OK",
  "Minneapolis-St. Paul-Bloomington, MN-WI",
  "St. Louis, MO-IL",
  "San Angelo, TX",
  "Birmingham, AL",
  "Seattle-Tacoma-Bellevue, WA",
  "Sheboygan, WI",
  "Provo-Orem-Lehi, UT",
  "Wenatchee-East Wenatchee, WA",
  "Atlanta-Sandy Springs-Roswell, GA",
  "Canton-Massillon, OH",
  "Owensboro, KY",
  "Mayaguez, PR",
  "Saginaw, MI",
  "Sacramento-Roseville-Folsom, CA",
  "Columbus, IN",
  "Indianapolis-Carmel-Greenwood, IN",
  "Sioux Falls, SD-MN",
  "Syracuse, NY",
  "Eau Claire, WI",
  "Tuscaloosa, AL",
  "Cape Girardeau, MO-IL",
  "Johnson City, TN",
  "York-Hanover, PA",
  "Greeley, CO",
  "Albany, GA",
  "Philadelphia-Camden-Wilmington, PA-NJ-DE-MD",
  "Rapid City, SD"
]

interface SearchbarProps {
  isLarge?: boolean;
}

interface ClearButtonProps {
  label: string;
  onClear: () => void;
}

// the x at the right end of a large box
function ClearButton({ label, onClear }: ClearButtonProps) {
  return (
    <button
      type="button"
      className={styles.clearButton}
      aria-label={label}
      // keeps the cursor where it is during the press. Without this the box loses it first, which
      // closes the list, and some browsers give it to the box itself
      onMouseDown={(event) => {
        event.preventDefault();
      }}
      onClick={onClear}
    >
      <IconX size={20} stroke={2} />
    </button>
  );
}

interface SuggestionListProps {
  isLarge: boolean;
  children: ReactNode;
}

// the list under a box. The large version puts the scrolling list inside a second element, which
// draws the rounded box. Searchbar.module.css says why
function SuggestionList({ isLarge, children }: SuggestionListProps) {
  // the large version draws the rounded box around the list that scrolls
  if (isLarge) {
    return (
      <div className={styles.dropdown}>
        <ul
          // a press on the scrollbar lands on the list itself. Left alone, it takes the cursor out of
          // the input, which closes the list. Presses on a suggestion are left to pick it
          onMouseDown={(event) => {
            if (event.target === event.currentTarget) {
              event.preventDefault();
            }
          }}
        >
          {children}
        </ul>
      </div>
    );
  }
  return <ul className={styles.dropdown}>{children}</ul>;
}

/**
 * Shows the two search boxes: one for an occupation and one for a metro. isLarge gives the home
 * page's version, with labels, icons, a bigger button and an x in each box that empties it. It stacks
 * on phones and takes its colors from the page. Without it, this is the small version at the top of
 * the other pages.
 *
 * It asks the API for suggestions while the visitor types, and opens the dashboard for the two
 * they pick. A search needs a picked suggestion from each list, because the dashboard looks up
 * codes and not the typed text.
 */
export default function Searchbar ({ isLarge = false }: SearchbarProps) {

  const API_URL = import.meta.env.VITE_API_URL;

  type Occupation = {
    occ_code: string;
    occ_title: string;
  };
  
  type Area = {
    cbsa_code: string;
    area_title: string;
  }

  // whether the cursor is in each box
  const [isOccupationFocused, setIsOccupationFocused] = useState(false);
  const [isAreaFocused, setIsAreaFocused] = useState(false);

  // which example each empty box is showing
  const [idleOccupationIndex, setIdleOccupationIndex] = useState(0);
  const [idleAreaIndex, setIdleAreaIndex] = useState(0);

  // these turn true when a suggestion is picked. Picking one changes the text in the box, and
  // that shouldn't ask for suggestions again
  const isSelectingOccupation = useRef(false);
  const isSelectingArea = useRef(false);

  // the text in each box
  const [queryOccupation, setQueryOccupation] = useState("");
  const [queryAreas, setQueryAreas] = useState("");

  // the suggestions under each box
  const [occupationSuggestions, setOccupationSuggestions] = useState<Occupation[]>([]);
  const [areaSuggestions, setAreaSuggestions] = useState<Area[]>([]);

  // the codes of the picked suggestions, which the dashboard needs
  const [selectedCbsaCode, setSelectedCbsaCode] = useState<string | null>(null);
  const [selectedOccCode, setSelectedOccCode] = useState<string | null>(null);

  // the latest suggestion request from each box. Cancelling it means its reply is never shown
  const occupationRequest = useRef<AbortController | null>(null);
  const areaRequest = useRef<AbortController | null>(null);

  // used to tell whether a click was outside a box
  const occupationSearchRef = useRef<HTMLDivElement>(null);
  const areaSearchRef = useRef<HTMLDivElement>(null);

  const navigate = useNavigate();

  // ties each label to its box
  const occupationId = useId();
  const areaId = useId();

  // show another example occupation every 3 seconds, until the visitor clicks in or types
  useEffect(() => {
    if (queryOccupation || isOccupationFocused) return;

    const timer = setInterval(() => {
      setIdleOccupationIndex((prev) =>
        (prev + 1) % idleOccupations.length
      );
    }, 3000);

    return () => clearInterval(timer);
  }, [queryOccupation, isOccupationFocused]);

  // do the same with example metros
  useEffect(() => {
    if (queryAreas || isAreaFocused) return;

    const timer = setInterval(() => {
      setIdleAreaIndex((prev) =>
        (prev + 1) % idleAreas.length
      );
    }, 3000);

    return () => clearInterval(timer);
  }, [queryAreas, isAreaFocused]);

  // asks the API for occupations that match the text. An empty box gets no suggestions. A reply is
  // shown only if no newer text has replaced its request and the cursor is still in the box, so a
  // slow one can't reopen the list
  const fetchOccupations = useCallback(async (query: string) => {
    // cancel the request for the earlier text
    occupationRequest.current?.abort();

    if (!query.trim()) {
      setOccupationSuggestions([]);
      return;
    }
    // send the new request, and keep hold of it so it can be cancelled
    const request = new AbortController();
    occupationRequest.current = request;
    try {
      const response = await fetch(
        `${API_URL}/occupations?q=${encodeURIComponent(query)}`,
        { signal: request.signal }
      );
      const data = await response.json();
      // drop the reply if it was cancelled, or if the visitor has left the box
      if (!request.signal.aborted && document.activeElement?.id === occupationId) {
        setOccupationSuggestions(data);
      }
    } catch (error) {
      // cancelling a request also lands here, and that isn't a problem to report
      if (!request.signal.aborted) {
        console.error(error);
      }
    }
  }, [API_URL, occupationId]);

  // does the same for metros, or lists a whole state if the text is a state's name
  const fetchAreas = useCallback(async (query: string) => {
    // cancel the request for the earlier text
    areaRequest.current?.abort();

    if (!query.trim()) {
      setAreaSuggestions([]);
      return;
    }
    // send the new request, and keep hold of it so it can be cancelled
    const request = new AbortController();
    areaRequest.current = request;
    try {
      const response = await fetch(
        `${API_URL}/areas?q=${encodeURIComponent(query)}`,
        { signal: request.signal }
      );
      const data = await response.json();
      // drop the reply if it was cancelled, or if the visitor has left the box
      if (!request.signal.aborted && document.activeElement?.id === areaId) {
        setAreaSuggestions(data);
      }
    } catch (error) {
      // cancelling a request also lands here, and that isn't a problem to report
      if (!request.signal.aborted) {
        console.error(error);
      }
    }
  }, [API_URL, areaId]);

  // look for occupations as the visitor types
  useEffect(() => {
    // skip this when the text changed because a suggestion was picked
    if (isSelectingOccupation.current) {
      isSelectingOccupation.current = false;
      return;
    }

    // wait a moment first, so fast typing doesn't send a request for every letter
    const timer = setTimeout(() => {
      fetchOccupations(queryOccupation);
    }, 100);

    return () => clearTimeout(timer);
  }, [queryOccupation, fetchOccupations]);

  // look for metros as the visitor types
  useEffect(() => {

    // skip this when the text changed because a suggestion was picked
    if (isSelectingArea.current) {
      isSelectingArea.current = false;
      return;
    }

    // wait a moment here too
    const timer = setTimeout(() => {
      fetchAreas(queryAreas);
    }, 100);

    return () => clearTimeout(timer);
  }, [queryAreas, fetchAreas]);

  // cancel any request still waiting when the search boxes leave the page
  useEffect(() => () => {
    occupationRequest.current?.abort();
    areaRequest.current?.abort();
  }, []);

  // close the occupation suggestions when the visitor clicks somewhere else
  useEffect(() => {
    function handleOccupationClickOutside(event: MouseEvent) {
      if (
        occupationSearchRef.current &&
        !occupationSearchRef.current.contains(event.target as Node)
      ) {
        setOccupationSuggestions([]);
      }
    }

    document.addEventListener("mousedown", handleOccupationClickOutside);

    return () => {
      document.removeEventListener("mousedown", handleOccupationClickOutside);
    };
  }, []);

 

// runs when the search button is clicked. Checks the search, then opens the dashboard
const handleSearch = async () => {

  // ask for a suggestion from each list if one hasn't been picked
  if (!selectedCbsaCode || !selectedOccCode) {
    toast.error("Please select a valid occupation and location from the dropdown.");
    return;
  }

  // ask the API whether it has data for the two together
  const response = await fetch(
  `${API_URL}/validate_search?cbsa_code=${selectedCbsaCode}&occ_code=${selectedOccCode}`
  );

  const data = await response.json();

  // stay on this page if it doesn't
  if (!data) {
    toast.error("No data available for this occupation and location. Select valid occupation and location from dropdown.");
    return;
  }

  // open the dashboard, and pass along the two names
  navigate(`/dashboard/${selectedCbsaCode}/${selectedOccCode}`, {
    state: {
      occupation: queryOccupation,
      area: queryAreas,
    },
  });
};


// close the metro suggestions when the visitor clicks somewhere else
useEffect(() => {
  function handleAreaClickOutside(event: MouseEvent) {
    if (
      areaSearchRef.current &&
      !areaSearchRef.current.contains(event.target as Node)
    ) {
      setAreaSuggestions([]);
    }
  }

  document.addEventListener("mousedown", handleAreaClickOutside);

  return () => {
    document.removeEventListener("mousedown", handleAreaClickOutside);
  };
}, []);

  // on the large version, a press on a box's empty space puts the cursor in its input, so the box
  // never looks in use without one. Presses on anything inside the box are left alone
  const focusInputOnPress = (inputId: string) => (event: ReactMouseEvent) => {
    if (event.target === event.currentTarget) {
      // stops the press from focusing the box itself, which would also close an open list
      event.preventDefault();
      document.getElementById(inputId)?.focus();
    }
  };

  // after the visitor leaves a large box, shows a long name from its start again. Firefox would leave
  // it scrolled to the end, and ignores the reset if it runs before the input has lost focus
  const showStartOfText = (input: HTMLInputElement) => {
    if (isLarge) {
      requestAnimationFrame(() => {
        input.scrollLeft = 0;
      });
    }
  };

  // empties the occupation box for the x button: forgets the pick, drops any reply still on its way
  // and puts the cursor in the box
  const clearOccupation = () => {
    occupationRequest.current?.abort();
    // update the page before moving the cursor, so focusing the box can't ask about the old text.
    // Marking it focused already stops an example from flashing by
    flushSync(() => {
      setQueryOccupation("");
      setSelectedOccCode(null);
      setOccupationSuggestions([]);
      setIsOccupationFocused(true);
    });
    document.getElementById(occupationId)?.focus();
  };

  // does the same for the metro box
  const clearArea = () => {
    areaRequest.current?.abort();
    flushSync(() => {
      setQueryAreas("");
      setSelectedCbsaCode(null);
      setAreaSuggestions([]);
      setIsAreaFocused(true);
    });
    document.getElementById(areaId)?.focus();
  };

  // occupation suggestions. They react when the mouse is pressed, because waiting for the full
  // click would let the box close the list first
  const occupationList = occupationSuggestions.length > 0 && (
    <SuggestionList isLarge={isLarge}>
      {occupationSuggestions.map((occupation) => (
        <li
          key={occupation.occ_code}
          onMouseDown={() => {
            // a reply still on its way mustn't bring the list back
            occupationRequest.current?.abort();
            isSelectingOccupation.current = true;
            setQueryOccupation(occupation.occ_title);
            setSelectedOccCode(occupation.occ_code);
            console.log(selectedOccCode);
            setOccupationSuggestions([]);
          }}
        >
          {occupation.occ_title}
        </li>
      ))}
    </SuggestionList>
  );

  // metro suggestions, which work the same way
  const areaList = areaSuggestions.length > 0 && (
    <SuggestionList isLarge={isLarge}>
      {areaSuggestions.map((areas) => (
        <li
          key={areas.cbsa_code}
          onMouseDown={() => {
            // drop a late reply here too
            areaRequest.current?.abort();
            isSelectingArea.current = true;
            setQueryAreas(areas.area_title);
            setSelectedCbsaCode(areas.cbsa_code);
            setAreaSuggestions([]);
          }}
        >
          {areas.area_title}
        </li>
      ))}
    </SuggestionList>
  );

  return ( 
    <div className = {`${styles.searchbarContainer} ${isLarge ? styles.large : ''}`}>

      {/* occupation box, with a moving example in it while it's empty */}
      <div tabIndex={-1} onBlur={() => setOccupationSuggestions([])} 
      onMouseDown={isLarge ? focusInputOnPress(occupationId) : undefined}
      className = {styles.occupationSearchContainer}>

        {isLarge && (
          <>
            <IconBriefcase className={styles.fieldIcon} size={24} stroke={1.75} />
            <label htmlFor={occupationId} className={styles.fieldLabel}>Occupation</label>
          </>
        )}

        <div className={styles.occupationInputContainer}>
          <AnimatePresence mode="wait">
            {!queryOccupation && !isOccupationFocused && (
              <motion.span
                key={idleOccupationIndex}
                className={styles.idleText}
                initial={{ y: 20, opacity: 0 }}
                animate={{ y: 0, opacity: 1 }}
                exit={{ y: -20, opacity: 0 }}
                transition={{ duration: 0.4 }}
              >
                {idleOccupations[idleOccupationIndex]}
              </motion.span>
            )}
          </AnimatePresence>

          {/* only the small version rounds the box's left end. On the large one, round corners
              would cut off the text, the highlight and the cursor */}
          <TextInput
            styles={{
              input: {
                font: 'inherit',
                ...(!isLarge && { borderRadius: '22px 0 0 22px' }),
              },
            }}
            id={occupationId}
            aria-label={isLarge ? undefined : 'Occupation'}
            type="text"
            value={queryOccupation}
            placeholder=""
            onChange={(e) => {
              // a reply still on its way is for the old text
              occupationRequest.current?.abort();
              setQueryOccupation(e.currentTarget.value);
              // forget the last pick, or the search would open it instead of the new text
              setSelectedOccCode(null);
            }}
            onFocus={() => {
              setIsOccupationFocused(true);
              setIsAreaFocused(false);
              fetchOccupations(queryOccupation);
            }}
            onBlur={(e) => {
              setIsOccupationFocused(false);
              showStartOfText(e.currentTarget);
            }}
          />

        </div>

        {isLarge && queryOccupation && (
          <ClearButton label="Clear occupation" onClear={clearOccupation} />
        )}

        {/* the large version shows its suggestions under the box they belong to */}
        {isLarge && occupationList}

    </div>

    {/* metro box. The small version has the search button at its right end */}
    <div tabIndex={-1} onBlur={() => setAreaSuggestions([])}  
    onMouseDown={isLarge ? focusInputOnPress(areaId) : undefined}
    className = {styles.areaSearchContainer}>
      
      {isLarge ? (
        <>
          <IconMapPin className={styles.fieldIcon} size={24} stroke={1.75} />
          <label htmlFor={areaId} className={styles.fieldLabel}>Metro area</label>
        </>
      ) : (
        <div className={styles.areaTip}>
          Tip: Type a full state name to view all CBSA areas in that state.
        </div>
      )}

      <div className={styles.areaInputContainer}>
        <AnimatePresence mode="wait">
          {!queryAreas && !isAreaFocused && (
            <motion.span
              key={idleAreaIndex}
              className={`${styles.idleText} ${styles.idleAreaText}`}
              initial={{ y: 20, opacity: 0 }}
              animate={{ y: 0, opacity: 1 }}
              exit={{ y: -20, opacity: 0 }}
              transition={{ duration: 0.4 }}
            >
              {idleAreas[idleAreaIndex]}
            </motion.span>
          )}
        </AnimatePresence>

        {/* the rounded right end and the space for a button are also only for the small version */}
        <TextInput
          styles={{
            input: {
              font: 'inherit',
              ...(!isLarge && { borderRadius: '0 22px 22px 0', paddingRight: '50px' }),
            },
          }}
          id={areaId}
          aria-label={isLarge ? undefined : 'Metro area'}
          value={queryAreas}
          placeholder=""
          onChange={(e) => {
            // the reply on its way is for the old text here too
            areaRequest.current?.abort();
            setQueryAreas(e.currentTarget.value);
            // forget the last pick here too
            setSelectedCbsaCode(null);
          }}
          onFocus={() => {
            setIsAreaFocused(true);
            setIsOccupationFocused(false);
            fetchAreas(queryAreas);
          }}
          onBlur={(e) => {
            setIsAreaFocused(false);
            showStartOfText(e.currentTarget);
          }}
          rightSection={!isLarge && (
            <ActionIcon
              style={{
                backgroundColor: '#2563EB'
              }}
              size={32}
              radius="xl"
              variant="filled"
              aria-label="Search area"
              onClick={handleSearch}
            >
              <IconSearch size={18} stroke={1.5}  />
            </ActionIcon>
          )}
        />

      </div>

      {isLarge && queryAreas && <ClearButton label="Clear metro area" onClear={clearArea} />}

      {isLarge && areaList}
      
    </div>

    {/* the large version has its own search button, which is wide on phones */}
    {isLarge && (
      <button type="button" className={styles.largeButton} onClick={handleSearch}>
        <IconSearch size={24} stroke={2} />
        <span>Search</span>
      </button>
    )}

    {/* the small version shows its suggestions under both boxes */}
    {!isLarge && occupationList}
    {!isLarge && areaList}

    
    
    </div>
  )
}