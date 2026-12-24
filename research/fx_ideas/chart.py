"""Share of EA accounts still alive by day. python chart.py ea_accounts.csv.gz out.png"""
import sys, numpy as np, pandas as pd, matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
d = pd.read_csv(sys.argv[1]); d = d[(d.sym == "EURUSD") & (d.tf == 15)]; x = np.arange(0, 366)
f, a = plt.subplots(figsize=(8, 4.6), dpi=200); plt.rcParams["font.family"] = "DejaVu Sans"
for sc, lab, c, pos in (("cent account ($6000 equivalent)", "$60 on a cent account", "#257de0", (200, 72)), ("$600 account", "$600, standard account", "#f47230", (118, 42)), ("as written", "$60, standard account", "#00b894", (100, 14))):
    v = d[d.sc == sc].dead.to_numpy(); y = [(v > k).mean() * 100 for k in x]; a.plot(x, y, color=c, lw=2); a.plot([pos[0] - 7, pos[0] - 1.5], [pos[1]] * 2, color=c, lw=3); a.text(*pos, lab, color="#191919", va="center", fontsize=10)
a.set(xlim=(0, 365), ylim=(0, 102), xlabel="Days since the EA was switched on", ylabel="Accounts still able to trade (%)"); a.xaxis.label.set_color("#666666"); a.yaxis.label.set_color("#666666")
a.set_title("The EA empties a $60 account, usually within weeks", loc="left", fontsize=13, color="#191919", pad=24); a.text(0, 1.03, "EUR/USD 15-minute chart, 202 start dates 2010-2021, 1:100 leverage, no top-ups", transform=a.transAxes, fontsize=9, color="#666666")
a.grid(axis="y", color="#e6e6e6", lw=.8); a.set_axisbelow(True); a.tick_params(colors="#666666", length=0)
for s in a.spines.values(): s.set_visible(False)
f.tight_layout(); f.savefig(sys.argv[2])
