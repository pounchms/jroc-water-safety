"""Score llm_extract.py result CSVs with the same rules as evaluate_parsers.py (site-level P/R/F1)."""
import sys, math
import pandas as pd
D = sys.argv[1]
SITES = pd.read_csv(f"{D}/river_sites.csv")
def hav(a, b, c, d):
    R = 6371000; p1, p2 = math.radians(a), math.radians(c)
    x = math.sin((p2-p1)/2)**2 + math.cos(p1)*math.cos(p2)*math.sin(math.radians(d-b)/2)**2
    return 2*R*math.asin(math.sqrt(x))
def nearest(lat, lon):
    if lat is None or pd.isna(lat): return None
    return min(SITES.itertuples(), key=lambda s: hav(lat, lon, s.latitude, s.longitude)).site_id
def score(gold, pred):
    c=w=fa=miss=abst=0
    for g,p in zip(gold,pred):
        has = g not in ("NONE","OFFLIST")
        if p is None: miss+=has; abst+= not has
        elif not has: fa+=1
        elif p==g: c+=1
        else: w+=1
    placed=c+w+fa; ns=c+w+miss
    P=c/placed if placed else float('nan'); R=c/ns if ns else float('nan'); F=2*P*R/(P+R) if P+R else float('nan')
    return dict(n=len(gold),right=c+abst,correct=c,wrong_site=w,false_alarm=fa,missed=miss,abstain=abst,P=round(P,3),R=round(R,3),F1=round(F,3))
h = pd.read_csv(f"{D}/holdout_notes.csv").dropna(subset=["note"]).reset_index(drop=True)
hg = h.gold_site.astype(str).str.strip().str.upper().tolist()
hard = pd.read_csv(f"{D}/hard_test_notes.csv")
for name, gold, path in (("holdout", hg, sys.argv[2]), ("hard", hard.gold_site.tolist(), sys.argv[3])):
    r = pd.read_csv(path)
    print(name, r.llm_model.iloc[0], score(gold, [nearest(a,b) for a,b in zip(r.map_lat, r.map_lon)]))
