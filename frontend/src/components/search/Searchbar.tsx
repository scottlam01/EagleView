import { useState, useRef, useEffect, useCallback } from 'react';
import { useNavigate } from "react-router-dom";
import styles from './Searchbar.module.css';
import { toast } from "sonner";
import { AnimatePresence, motion } from "motion/react";
import { TextInput, ActionIcon } from '@mantine/core';

import { IconSearch } from '@tabler/icons-react';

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

/**
 * Takes nothing, and shows the two search boxes: one for an occupation and one for a metro.
 *
 * It asks the API for suggestions while the visitor types, and opens the dashboard for the two
 * they pick. A search needs a picked suggestion from each list, because the dashboard looks up
 * codes and not the typed text.
 */
export default function Searchbar () {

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

  // used to tell whether a click was outside a box
  const occupationSearchRef = useRef<HTMLDivElement>(null);
  const areaSearchRef = useRef<HTMLDivElement>(null);

  const navigate = useNavigate();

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

  // asks the API for occupations that match the text. An empty box gets no suggestions
  const fetchOccupations = useCallback(async (query: string) => {
    if (!query.trim()) {
      setOccupationSuggestions([]);
      return;
    }
    try {
      const response = await fetch(
        `${API_URL}/occupations?q=${encodeURIComponent(query)}`
      );
      const data = await response.json();
      setOccupationSuggestions(data);
    } catch (error) {
      console.error(error);
    }
  }, [API_URL]);

  // asks the API for metros that match the text, or for a whole state if it's a state's name
  const fetchAreas = useCallback(async (query: string) => {
    if (!query.trim()) {
      setAreaSuggestions([]);
      return;
    }
    try {
      const response = await fetch(
        `${API_URL}/areas?q=${encodeURIComponent(query)}`
      );
      const data = await response.json();
      setAreaSuggestions(data);
    } catch (error) {
      console.error(error);
    }
  }, [API_URL]);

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

  return ( 
    <div className = {styles.searchbarContainer}>

      {/* occupation box, with a moving example in it while it's empty */}
      <div tabIndex={-1} onBlur={() => setOccupationSuggestions([])} 
      className = {styles.occupationSearchContainer}>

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

          <TextInput
            styles={{
              input: {
                font: 'inherit',
                borderRadius: '22px 0 0 22px',
              },
            }}
            type="text"
            value={queryOccupation}
            placeholder=""
            onChange={(e) => {
              setQueryOccupation(e.currentTarget.value);
              // forget the last pick, or the search would open it instead of the new text
              setSelectedOccCode(null);
            }}
            onFocus={() => {
              setIsOccupationFocused(true);
              setIsAreaFocused(false);
              fetchOccupations(queryOccupation);
            }}
            onBlur={() => setIsOccupationFocused(false)}
          />

        </div>

    </div>

    {/* metro box, with the search button at its right end */}
    <div tabIndex={-1} onBlur={() => setAreaSuggestions([])}  
    className = {styles.areaSearchContainer}>
      
      <div className={styles.areaTip}>
        Tip: Type a full state name to view all CBSA areas in that state.
      </div>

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

        <TextInput
          styles={{
            input: {
              font: 'inherit',
              borderRadius: '0 22px 22px 0',
              paddingRight: '50px',
            },
          }}
          value={queryAreas}
          placeholder=""
          onChange={(e) => {
            setQueryAreas(e.currentTarget.value);
            // forget the last pick here too
            setSelectedCbsaCode(null);
          }}
          onFocus={() => {
            setIsAreaFocused(true);
            setIsOccupationFocused(false);
            fetchAreas(queryAreas);
          }}
          onBlur={() => setIsAreaFocused(false)}
          rightSection={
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
          }
        />

      </div>
      
    </div>

    {/* occupation suggestions. They react when the mouse is pressed, because waiting for the full
        click would let the box close the list first */}
    {occupationSuggestions.length > 0 && (
      <ul className={styles.dropdown}>
        {occupationSuggestions.map((occupation) => (
          <li
            key={occupation.occ_code}
            onMouseDown={() => {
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
      </ul>
    )}

    {/* metro suggestions, which work the same way */}
    {areaSuggestions.length > 0 && (
      <ul className={styles.dropdown}>
        {areaSuggestions.map((areas) => (
          <li
            key={areas.cbsa_code}
            onMouseDown={() => {
              isSelectingArea.current = true;
              setQueryAreas(areas.area_title);
              setSelectedCbsaCode(areas.cbsa_code);
              setAreaSuggestions([]);
            }}
          >
            {areas.area_title}
          </li>
        ))}
      </ul>
    )}

    
    
    </div>
  )
}