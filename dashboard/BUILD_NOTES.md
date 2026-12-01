# JROC dashboard rebuild: backgrounds and visuals

## Opening the dashboard on another computer
- No Power BI? Open `dashboard.pdf`, an export of every page.
- `dashboard.pbix` opens in Power BI Desktop (free, Windows only). The data is saved inside the file, so it opens and shows the last refreshed numbers on any computer.
- **Refresh** will fail at first: the file still points to the CSVs at their path on the laptop it was built on. To fix it once: Home > Transform data (arrow) > Data source settings > select each source > Change Source > browse to the same file in your copy of this repo (`poc_location_pipeline\incidents_public.csv`, `poc_location_pipeline\parser_eval.csv`) > OK > Close > Refresh. Power BI remembers the new paths after you save.

## Setup (once)
1. View > Themes > Browse for themes > `JROC_theme.json`. Visual backgrounds and borders turn off, since the panels are part of the background image.
2. Every page: Format page > Canvas settings > Type **16:9 (1280 x 720)**. Her two pages are currently different sizes (1280x720 and 1920x1080).
3. Format page > Canvas background > Image = `backgrounds/JROC_bg_<page>_v2.png` (the only backgrounds the dashboard uses), Image fit = **Fit**, Transparency = **0%**.
4. Delete the logo image visual and the title text boxes. Both are now part of the background.
5. Position each visual by typing X/Y/W/H in Format > General > Properties. Run `python build_bg.py` to write `_GUIDE.svg` files that show every slot with its exact numbers.
6. The background PNGs are 2560x1440 (2x) so they stay sharp on Publish to web. To edit any text, change `build_bg.py`, rerun it, and export the `.svg` it writes to PNG (Figma or Inkscape).

## Data
- One table: `incidents_public.csv` (the redacted file, never `incidents_geocoded.csv`).
- Add `parser_eval.csv` for page 2. Use the current F1 numbers from the README "Start here" table (cross-model 0.80/0.97, Claude-written 0.90/0.98, hard 0.70/0.95), not the older rows.
- Sort method_group by method_order (Column tools > Sort by column), then chart > Sort axis > method_group, ascending.
- Calculated columns (each value is cleaned up first, and anything that doesn't match shows as "CHECK: <value>" instead of being silently miscounted):
```
outcome_group =
VAR c = LOWER ( TRIM ( incidents_public[incident_class] ) )
RETURN
    SWITCH ( c,
        "fatality_recovery", "Fatality / recovery",
        "working_rescue", "Rescue",
        "good_intent_cancelled", "Cancelled before contact",
        "assist_no_rescue", "Assist / medical",
        "medical_eval", "Assist / medical",
        "CHECK: " & c )

method_group =
VAR m = LOWER ( TRIM ( incidents_public[location_method] ) )
VAR w = CONTAINSSTRING ( incidents_public[firefighter_narrative], "[w3w]" )
RETURN
    SWITCH ( TRUE (),
        m = "llm_what3words", "what3words",
        m = "llm_gps", "GPS",
        m = "llm_site", "Place name",
        m = "llm_off_list" && w, "what3words, invalid address",
        m = "llm_off_list", "Description, no named site",
        m = "unplaced", "No location in note",
        "CHECK: " & m )

-- New column. Built from location_method, not method_group (sorting by a column derived from method_group would be a circular dependency)
method_order =
VAR m = LOWER ( TRIM ( incidents_public[location_method] ) )
VAR w = CONTAINSSTRING ( incidents_public[firefighter_narrative], "[w3w]" )
RETURN
    SWITCH ( TRUE (),
        m = "llm_what3words", 1,  m = "llm_gps", 2,  m = "llm_site", 3,
        m = "llm_off_list" && w, 4,  m = "llm_off_list", 5,  m = "unplaced", 6, 99 )

-- New column. Use as bar color: fx > Field value > Method Color, summarization First
Method Color = IF ( incidents_public[method_order] <= 3, "#1F6A9C", "#9A968C" )
```

- parser_eval columns (Table tools > New column, NOT New measure). Sort test_set_label by test_set_order; filter test_set is not "main" on the F1 chart:
```
test_set_label =
SWITCH ( parser_eval[test_set],
    "main_llm", "Claude-written notes (374)",
    "holdout", "Cross-model, ChatGPT-written (39)",
    "hard", "Hard cases (38)",
    "CHECK: " & parser_eval[test_set] )

test_set_order = SWITCH ( parser_eval[test_set], "main_llm", 1, "holdout", 2, "hard", 3, 9 )
```

## Measures (DAX)
```
Calls = COUNTROWS(incidents_public)
Crew Contact = CALCULATE([Calls], incidents_public[incident_class] <> "good_intent_cancelled")
On Map = CALCULATE([Calls], incidents_public[on_map] = TRUE())
Pct Placed =
VAR placed =
    CALCULATE ( [Calls],
        REMOVEFILTERS ( incidents_public[on_map] ),
        incidents_public[on_map] = TRUE () )
VAR contact =
    CALCULATE ( [Calls],
        REMOVEFILTERS ( incidents_public[on_map], incidents_public[map_layer] ),
        incidents_public[incident_class] <> "good_intent_cancelled" )
RETURN DIVIDE ( placed, contact )
-- The denominator ignores the page's on_map filter and the map-layer slicer. No slicers set = 70.3% (263/374).
Rescued = SUM(incidents_public[rescued_count])
```
Median place-name error is **217 m**: the median `sim_error_m` of the 184 incidents with `location_method = llm_site` and `on_map = TRUE`. Use 217 everywhere. `location_match_summary.csv` says 224 m because it also counts the 53 place-name calls cancelled before a crew arrived, which never appear on the map.

## Page 1: Where incidents happen
- **Page filter:** on_map = TRUE.
- **Azure Map** (16,144,816,512): Latitude = map_lat, Longitude = map_lon, Size = Calls, Legend = map_layer (site_circle = #1F6A9C at about 50% fill transparency, precise_point = #C27323). Basemap Grayscale-light. Tooltips: parsed_site, outcome_group, method_group. Leave bubble clustering off. Site-center hits stack on one coordinate, so they become one sized circle without any setup, and exact points stay separate dots. The legend strip under the map is part of the background, so turn off the visual's own legend.
- **Cards** (3 tiles): On Map, Pct Placed (subtitle "of calls where a crew reached a person"), Rescued.
- **Horizontal bar** (844,240,420,448): parsed_site by On Map, sorted descending, one color (#1F6A9C), data labels on, gridlines off. Clicking a bar filters the map.
- Slicers (dropdown style, in the top strip): year, outcome_group, activity_type, map_layer.

## Page 2: How notes become map points
- **Four cards:** Calls > Crew Contact > On Map | median place-name error. The chevrons and the divider are part of the background.
- **Bar** (16,192,612,496): method_group by Crew Contact, horizontal. what3words/GPS/Place name in blue, "Place not on site list" and "Not placeable" in gray #9A968C. Data labels show count and % of total. This shows the 30% that can't be placed, which is the argument for a consistent location convention.
- **Clustered bar** (640,192,624,268): F1 by test set, series = parser (rules #9A968C, LLM #1F6A9C). X axis 0 to 1. Data labels on.
- **Table** (640,472,624,216): 4-5 hand-picked rows: firefighter_narrative (word wrap on), method_group, parsed_site. Include one what3words row (shown as ///[w3w]), one GPS row, one misspelled place name, and one unplaceable note.

## Page 3: When and who
- **Page filter:** incident_class is not good_intent_cancelled (374 crew-contact calls).
- New columns (Table view > New column):
```
month_name = FORMAT ( DATE ( 2000, incidents_public[month], 1 ), "mmm" )
season = SWITCH ( TRUE (), incidents_public[month] IN { 12, 1, 2 }, "Winter", incidents_public[month] IN { 3, 4, 5 }, "Spring", incidents_public[month] IN { 6, 7, 8 }, "Summer", "Fall" )
season_order = SWITCH ( TRUE (), incidents_public[month] IN { 12, 1, 2 }, 1, incidents_public[month] IN { 3, 4, 5 }, 2, incidents_public[month] IN { 6, 7, 8 }, 3, 4 )
site_label = incidents_public[parsed_site]
site_order = SWITCH ( incidents_public[parsed_site], "Bosher Dam", 1, "Huguenot Flatwater", 2, "Z-Dam Area", 3, "Pony Pasture", 4, "42nd Street", 5, "Reedy Creek", 6, "Belle Isle", 7, "Tredegar / Canal Walk", 8, "Brown's Island", 9, "Pipeline Rapids", 10, "Mayo Bridge", 11, "Ancarrow's Landing", 12, 99 )
outcome_order = SWITCH ( incidents_public[incident_class], "fatality_recovery", 1, "working_rescue", 2, "good_intent_cancelled", 4, 3 )
```
- Sort by column: month_name by month, season by season_order, site_label by site_order, outcome_group by outcome_order. Do NOT sort parsed_site by site_order (circular dependency). Use site_label in place of parsed_site on this page.
- **Slicers:** year, site_label, outcome_group (W 400 x H 36 at X 24 / 432 / 840, Y 90).
- **Column** (16,144,612,262): month_name by Calls, one color, data labels on. Check: peaks in July (91), lowest in March (5).
- **100% stacked bar** (16,418,612,270): activity_type by outcome_group, sorted by Calls. Colors: Fatality/recovery #7B4FA0, Rescue #C27323, Assist/medical #1F6A9C.
- **Matrix** (640,144,624,544): site_label x season, Calls. Filter: site_label not blank. Background gradient from #E8F1F7 to #0B3F63, font white when value >= 12, subtotals off. Seasons, not months: by month, 47 of 144 cells are empty; by season, 2 of 48. Check: Pony Pasture summer = 22.
- No PFD vs outcome chart: the generator didn't model a PFD effect, so the chart would show that PFDs don't matter.

## Leave out
- Year-over-year trend lines. The yearly totals (82-93) were set by hand in the generator, so a trend line would present a setting as a finding.
- Pie charts.
- Any discharge vs. incidents chart. It's circular by construction (r = 0.84-0.89 with the synthetic risk inputs).
- Clustered columns of site x incident class (12 x 5 = 60 bars).
