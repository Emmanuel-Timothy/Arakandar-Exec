import os
import pandas as pd, numpy as np
from sim import *; from strats import *; from grid import COINS
t = pd.concat([go(s,"1h",donchian(bars(s,"1h"),96,3,0,384,True,"both")) for s in COINS], ignore_index=True)
e=pd.read_csv(os.environ.get("DAILY_TREND_EQUITY", "backtests/crypto_trend_daily/equity.csv"),parse_dates=["day"]).set_index("day").equity; e.index=e.index.tz_localize("UTC")
re=(e.diff()/10000).fillna(0)
def st(r):
    eq=(1+r).cumprod(); yrs=len(r)/365.25
    return dict(cagr=round(eq.iat[-1]**(1/yrs)-1,3), sharpe=round(r.mean()/r.std()*365**.5,2), dd=round((eq/eq.cummax()-1).min(),3), pct_day=round(r.mean()*100,3))
for side in ["both","long"]:
  t = pd.concat([go(s,"1h",donchian(bars(s,"1h"),96,3,0,384,True,side)) for s in COINS], ignore_index=True)
  for a,b in (("2020-01-01","2022-12-31"),("2023-01-01","2026-12-11")):
    portfolio(t,0.0025,1,1.5,a,b); eq=mtm(1.0,a,b)   # fixed-ish: notional sized off exit-marked equity
    rd=(eq.diff()/eq.shift()).fillna(0)
    x=pd.concat([re.loc[a:b],rd],axis=1,keys=["daily","brk"]).dropna()
    print(side,a[:4],b[:4],"corr",round(x.corr().iat[0,1],2),"daily",st(x.daily),"brk",st(x.brk),"50/50",st(x.mean(1)))
    if a>"2022": print("   2025-26", "daily",st(x.daily.loc["2025":]),"brk",st(x.brk.loc["2025":])); m=(1+x.brk).resample("ME").prod()-1; print("   worst month",round(m.min(),3),"losing months",round((m<0).mean(),2))
