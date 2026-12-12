import pandas as pd, numpy as np
from sim import *; from strats import *; from grid import COINS
g = pd.read_pickle("grid.pkl"); d = g[(g.fam=="donchian")&(g.tf=="1h")]
print("neighbourhood: 1h donchian holdout sharpe by N,k (trail0, no filt-> both)")
d = d.assign(N=d.p.str[0], k=d.p.str[1], tr=d.p.str[2], mb=d.p.str[3]/d.p.str[0], f=d.p.str[4], sd=d.p.str[5])
print(d[(d.tr==0)&(d.mb==4)].pivot_table(index=["N"], columns=["k","sd"], values="ho_sharpe").round(2))
print(d[(d.tr==0)&(d.mb==4)].pivot_table(index=["N"], columns=["k","sd"], values="dev_sharpe").round(2))
def tr(p): return pd.concat([go(s,"1h",donchian(bars(s,"1h"),*p)) for s in COINS], ignore_index=True)
t = tr((96,3,0,384,True,"both"))
for risk,ct,cT in [(0.005,2,3),(0.0025,1,1),(0.005,1,1.5),(0.0025,1,1.5)]:
    for nm,(a,b) in (("dev",("2020-01-01","2023-01-01")),("ho",("2023-01-01","2026-12-12")),("all",("2020-01-01","2026-12-12"))):
        res=portfolio(t,risk,ct,cT,a,b); st=stats(res,t,a,b)
        print(risk,ct,cT,nm,{k:round(float(v),4) for k,v in st.items()})
res=portfolio(t,0.0025,1,1.5,"2020-01-01","2026-12-12"); s=res[0]
print("yearly", s.resample("YE").last().pct_change().fillna(s.resample("YE").last().iloc[0]-1).round(3).to_dict())
m=s.resample("ME").last().pct_change().dropna(); print("worst month",m.min().round(3),"losing months",(m<0).mean().round(2))
print("by coin net bp", t.groupby("sym").net.mean().mul(1e4).round(1).to_dict(), "long/short", t.groupby("d").net.mean().mul(1e4).round(1).to_dict())
# sensitivity: double costs
t2=t.copy(); t2["net"]=t2.gross-2*t2.cost; t2["cost"]=2*t2.cost
print("2x costs ho", {k:round(float(v),3) for k,v in stats(portfolio(t2,0.0025,1,1.5,"2023-01-01","2026-12-12"),t2,"2023-01-01","2026-12-12").items()})
s.to_pickle("donch_eq.pkl")
