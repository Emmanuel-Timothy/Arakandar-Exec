"""python ea_report.py SYM Y0-Y1 EVERY TF[,TF] [full]  -> $WORK/ea_*.csv (one row per started account). Then: python ea_report.py merge"""
import glob, json, sys
from ea_sim import *
WORK = os.environ.get("WORK", "/tmp/fxd/work"); os.makedirs(WORK, exist_ok=True)
if sys.argv[1] == "merge":
    d = pd.concat([pd.read_csv(f) for f in glob.glob(f"{WORK}/ea_*.csv")]); d = d.drop_duplicates(["sym", "tf", "sc", "start"])
    r = [dict(sym=k[0], tf=k[1], sc=k[2], **summarise(g)) for k, g in d.groupby(["sym", "tf", "sc"])]
    x = pd.DataFrame(r); print(x.to_string()); json.dump(r, open(f"{WORK}/ea.json", "w")); d.to_csv(f"{WORK}/ea_accounts.csv.gz", index=False); sys.exit()
sym, yr, every, tfs = sys.argv[1], [int(y) for y in sys.argv[2].split("-")], int(sys.argv[3]), [int(x) for x in sys.argv[4].split(",")]
T = ticks(sym, range(yr[0], yr[1] + 1)); sc = {"as written": {}}
if len(sys.argv) > 5:
    sc |= {"raw ECN spread": dict(half=-1.0), "no spread at all": dict(half=0.0), "no lot increase": dict(mult=1.0), "no averaging": dict(max_op=1),
           "20% loss cut": dict(max_loss_pct=0.2), "$600 account": dict(bal=600.0), "cent account ($6000 equivalent)": dict(cent=True)}
for tf in tfs:
    for name, kw in sc.items():
        d = study(sym, T, tf, every, **kw); d.insert(0, "sym", sym); d.insert(1, "tf", tf); d.insert(2, "sc", name)
        d.to_csv(f"{WORK}/ea_{sym}_{yr[0]}_{tf}_{'full' if len(sys.argv) > 5 else 'base'}_{list(sc).index(name)}.csv", index=False)
