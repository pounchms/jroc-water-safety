"""Build JROC Power BI page backgrounds (1280x720 design units, exported at 2x)."""
import base64, json, math, pathlib

OUT = pathlib.Path(__file__).parent / "backgrounds"
OUT.mkdir(exist_ok=True)
LOGO = base64.b64encode((pathlib.Path(__file__).parent / "logo_clean.png").read_bytes()).decode()

# brand
RIVER = "#054F7D"; RIVER_D = "#033A5C"; GREEN = "#7A9D4B"; BROWN = "#7A441B"
PAPER = "#F3F0E8"; PANEL = "#FFFFFF"; LINE = "#E2DCCF"; INK = "#2B2A27"; MUTED = "#7A7568"
AMBER = "#C27323"; DOT_BLUE = "#1F6A9C"

W, H = 1280, 720
HEAD = 72

CENTER = "37.559948,-77.575019;37.55714,-77.56399;37.55665,-77.56133;37.55667,-77.5603;37.55668,-77.55959;37.55704,-77.55807;37.55871,-77.55467;37.56121,-77.54828;37.56167,-77.54612;37.56167,-77.54301;37.561,-77.53825;37.56081,-77.53696;37.56063,-77.53078;37.56016,-77.52901;37.55898,-77.52701;37.55867,-77.52649;37.55751,-77.52564;37.55722,-77.52543;37.55517,-77.52432;37.55405,-77.52311;37.55265,-77.52195;37.55179,-77.51838;37.5518,-77.51681;37.55046,-77.51247;37.54893,-77.50895;37.54559,-77.50441;37.54222,-77.50098;37.54168,-77.50041;37.54103,-77.49976;37.54083,-77.49956;37.54009,-77.49847;37.53952,-77.49761;37.5386,-77.49537;37.53665,-77.49241;37.53643,-77.49235;37.53505,-77.49178;37.53446,-77.49004;37.53346,-77.48771;37.53228,-77.48503;37.53129,-77.48282;37.52846,-77.47709;37.52824,-77.47437;37.52781,-77.4698;37.5274,-77.46591;37.52773,-77.46497;37.52903,-77.46035;37.52909,-77.45994;37.52959,-77.45739;37.52995,-77.45535;37.53021,-77.4544;37.53166,-77.45287;37.53196,-77.45216;37.5322,-77.45164;37.53272,-77.45114;37.53217,-77.44689;37.53176,-77.44543;37.53172,-77.44529;37.53149,-77.44446;37.53019,-77.44264;37.53008,-77.44197;37.53007,-77.44196;37.53007,-77.44191;37.5287,-77.44036;37.52812,-77.43945;37.52788,-77.43778;37.52777,-77.4365;37.52771,-77.43536;37.52767,-77.43298;37.52762,-77.42986;37.52694,-77.42777;37.52639,-77.4261;37.52471,-77.42285;37.5235,-77.42061;37.52278,-77.41952;37.52249,-77.41909;37.52181,-77.41857;37.52161,-77.41842;37.52045,-77.41789;37.51932,-77.41751;37.51801,-77.41732;37.51567,-77.4173;37.51095,-77.41734;37.50675,-77.41789;37.50469,-77.41866;37.50382,-77.41922;37.50276,-77.4199;37.50011,-77.42179"
PTS = [tuple(map(float, p.split(","))) for p in CENTER.split(";")]
SITES = [(37.552224,-77.517472),(37.561655,-77.542582),(37.559948,-77.575019),(37.528301,-77.475311),
         (37.52716,-77.469861),(37.530741,-77.455404),(37.533637,-77.445376),(37.532563,-77.441084),
         (37.528074,-77.43403),(37.558554,-77.526598),(37.531882,-77.434462),(37.520293,-77.417614)]

def river_path(x0, x1, y0, y1):
    lats = [p[0] for p in PTS]; lons = [p[1] for p in PTS]
    lo0, lo1, la0, la1 = min(lons), max(lons), min(lats), max(lats)
    f = lambda la, lo: (x0 + (lo - lo0) / (lo1 - lo0) * (x1 - x0), y1 - (la - la0) / (la1 - la0) * (y1 - y0))
    d = "M" + " L".join(f"{x:.1f},{y:.1f}" for x, y in (f(*p) for p in PTS))
    dots = [f(*s) for s in SITES]
    return d, dots

def panel(x, y, w, h, r=10):
    return (f'<rect x="{x}" y="{y+1}" width="{w}" height="{h}" rx="{r}" fill="#3C2A14" opacity="0.05"/>'
            f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}" fill="{PANEL}" stroke="{LINE}" stroke-width="1"/>')

def header(title, sub):
    d, dots = river_path(500, 880, 12, 60)
    dot_svg = "".join(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="2.6" fill="#FFFFFF" opacity="0.55"/>' for x, y in dots)
    return f'''
<defs>
  <linearGradient id="hg" x1="0" y1="0" x2="1" y2="0">
    <stop offset="0" stop-color="{RIVER_D}"/><stop offset="1" stop-color="{RIVER}"/>
  </linearGradient>
</defs>
<rect x="0" y="0" width="{W}" height="{HEAD}" fill="url(#hg)"/>
<path d="{d}" fill="none" stroke="#FFFFFF" stroke-opacity="0.10" stroke-width="9" stroke-linecap="round" stroke-linejoin="round"/>
<path d="{d}" fill="none" stroke="#9CC7E4" stroke-opacity="0.45" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>
{dot_svg}
<rect x="0" y="{HEAD}" width="{W*0.72:.0f}" height="3" fill="{GREEN}"/>
<rect x="{W*0.72:.0f}" y="{HEAD}" width="{W*0.28:.0f}" height="3" fill="{BROWN}"/>
<image href="data:image/png;base64,{LOGO}" x="14" y="10" width="73" height="52"/>
<text x="100" y="33" font-family="Inter" font-weight="600" font-size="20" fill="#FFFFFF" letter-spacing="-0.2">{title}</text>
<text x="100" y="53" font-family="Inter" font-size="11.5" fill="#FFFFFF" fill-opacity="0.78">{sub}</text>
<g transform="translate(1122,14)">
  <rect width="142" height="44" rx="8" fill="#F2C46D"/>
  <text x="71" y="20" text-anchor="middle" font-family="Inter" font-weight="700" font-size="11.5" fill="{BROWN}" letter-spacing="1.2">SYNTHETIC DATA</text>
  <text x="71" y="34" text-anchor="middle" font-family="Inter" font-weight="500" font-size="9.5" fill="{BROWN}" fill-opacity="0.85">proof of concept</text>
</g>'''

FOOT = (f'<text x="16" y="709" font-family="Inter" font-size="9" fill="{MUTED}">All incidents are synthetic, generated for this proof of concept. '
        f'They do not show where incidents really happen.</text>'
        f'<text x="1264" y="709" text-anchor="end" font-family="Inter" font-size="9" fill="{MUTED}">River geometry © OpenStreetMap contributors · what3words addresses redacted</text>')

def chevron(x, y):
    return f'<path d="M{x},{y-12} L{x+10},{y} L{x},{y+12}" fill="none" stroke="{AMBER}" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"/>'

# ---- slot specs: (label, x, y, w, h)  — visuals, used for annotated guides
PAGES = {
 "1_where": dict(
   title="Where incidents happen",
   sub="Incidents where a crew reached a person, placed on the map from firefighter notes",
   panels=[(16,84,1248,48),(16,144,816,544),(844,144,132,84),(988,144,132,84),(1132,144,132,84),(844,240,420,448)],
   slots=[("Slicers: Year · Incident type · Activity · Map layer",24,90,1232,36),
          ("Azure Map: lat/lon, size = count, legend = map_layer",16,144,816,512),
          ("Card: on map",844,144,132,84),("Card: % placed",988,144,132,84),("Card: rescued",1132,144,132,84),
          ("Bar (horizontal): incidents by site, sorted",844,240,420,448)],
   extra="legend"),
 "2_how": dict(
   title="How notes become map points",
   sub="AI reader: Qwen 2.5 14B, run locally on one PC · compared against a simple word search",
   panels=[(16,84,292,96),(336,84,292,96),(656,84,292,96),(972,84,292,96),(16,192,612,496),(640,192,624,268),(640,472,624,216)],
   slots=[("Card: total calls",16,84,292,96),("Card: crew reached a person",336,84,292,96),("Card: placed on map",656,84,292,96),
          ("Card: median place-name error (m)",972,84,292,96),
          ("Bar: how each incident was placed (method)",16,192,612,496),
          ("Clustered bar: F1, word search vs AI reader, by test set",640,192,624,268),
          ("Table: sample note → method → site",640,472,624,216)],
   extra="funnel"),
 "3_patterns": dict(
   title="When and who",
   sub="Seasonality, activities and outcomes. These shapes come from the generator's settings, not observed trends",
   panels=[(16,84,1248,48),(16,144,612,262),(16,418,612,270),(640,144,624,544)],
   slots=[("Slicers: Site · Incident type · Map layer",24,90,1232,36),
          ("Column: incidents by month (all years pooled)",16,144,612,262),
          ("100% bar: activity × outcome group",16,418,612,270),
          ("Matrix heatmap: site × month, blue scale",640,144,624,544)],
   extra=None),
}

def legend_strip():
    y = 672
    return (f'<line x1="28" y1="656" x2="820" y2="656" stroke="{LINE}"/>'
            f'<circle cx="40" cy="{y}" r="8" fill="{DOT_BLUE}" fill-opacity="0.45" stroke="{DOT_BLUE}" stroke-width="1"/>'
            f'<text x="56" y="{y+3.5}" font-family="Inter" font-size="10.5" fill="{INK}"><tspan font-weight="600">Place-name match</tspan>'
            f'<tspan fill="{MUTED}">  one circle per site, sized by count</tspan></text>'
            f'<circle cx="372" cy="{y}" r="4" fill="{AMBER}" stroke="#FFFFFF" stroke-width="1.5"/>'
            f'<text x="384" y="{y+3.5}" font-family="Inter" font-size="10.5" fill="{INK}"><tspan font-weight="600">what3words or GPS</tspan>'
            f'<tspan fill="{MUTED}">  exact point from the note</tspan></text>')

def funnel_marks():
    s = chevron(317, 132) + chevron(637, 132)
    s += f'<line x1="960" y1="96" x2="960" y2="168" stroke="{LINE}" stroke-width="1.5" stroke-dasharray="3 3"/>'
    # accent bars on tiles
    for x, c in [(16, DOT_BLUE), (336, DOT_BLUE), (656, DOT_BLUE), (972, AMBER)]:
        s += f'<rect x="{x+14}" y="92" width="28" height="3" rx="1.5" fill="{c}"/>'
    return s

def build(key, spec, guide=False):
    body = [f'<rect width="{W}" height="{H}" fill="{PAPER}"/>', header(spec["title"], spec["sub"])]
    body += [panel(*p) for p in spec["panels"]]
    if spec["extra"] == "legend": body.append(legend_strip())
    if spec["extra"] == "funnel": body.append(funnel_marks())
    body.append(FOOT)
    if guide:
        for lab, x, y, w, h in spec["slots"]:
            body.append(f'<rect x="{x+3}" y="{y+3}" width="{w-6}" height="{h-6}" rx="6" fill="#1F6A9C" fill-opacity="0.06" stroke="#1F6A9C" stroke-width="1.2" stroke-dasharray="5 4"/>')
            fs = 10.5 if w > 200 else 9.5
            body.append(f'<text x="{x+12}" y="{y+20}" font-family="Inter" font-weight="600" font-size="{fs}" fill="#1F4E79">{lab}</text>')
            body.append(f'<text x="{x+12}" y="{y+34}" font-family="Inter" font-size="9" fill="#4F6F8F">X {x}  Y {y}  W {w}  H {h}</text>'
                        if h > 40 else
                        f'<text x="{x+w-12}" y="{y+22}" text-anchor="end" font-family="Inter" font-size="9" fill="#4F6F8F">X {x}  Y {y}  W {w}  H {h}</text>')
        body.append(f'<g transform="translate(912,22)"><rect width="196" height="28" rx="6" fill="none" stroke="#FFFFFF" stroke-opacity="0.7" stroke-dasharray="4 3"/>'
                    f'<text x="98" y="18" text-anchor="middle" font-family="Inter" font-size="9.5" fill="#FFFFFF">Page navigator  X912 Y22 W196 H28</text></g>')
    svg = f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}">{"".join(body)}</svg>'
    name = f'JROC_bg_{key}{"_GUIDE" if guide else ""}'
    (OUT / f"{name}.svg").write_text(svg)
    return name

names = []
for k, s in PAGES.items():
    names.append(build(k, s)); names.append(build(k, s, guide=True))
json.dump(names, open(OUT / "names.json", "w"))
print(names)
