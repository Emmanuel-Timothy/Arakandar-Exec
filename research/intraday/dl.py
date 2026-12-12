import sys, time, requests, numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
URL="https://data-api.binance.vision/api/v3/klines"
S=requests.Session()
def get(sym,start):
    for a in range(8):
        try:
            r=S.get(URL,params=dict(symbol=sym,interval="5m",startTime=start,limit=1000),timeout=15)
            if r.status_code==200: return r.json()
        except Exception as e: pass
        time.sleep(1.5*2**a)
    raise RuntimeError(sym,start)
def dl(sym,start="2020-01-01",end="2026-12-12"):
    s=int(pd.Timestamp(start,tz="UTC").timestamp()*1000); e=int(pd.Timestamp(end,tz="UTC").timestamp()*1000)
    starts=list(range(s,e,1000*300_000))
    with ThreadPoolExecutor(8) as ex: chunks=list(ex.map(lambda t:get(sym,t),starts))
    rows=[r for c in chunks for r in c]
    df=pd.DataFrame(rows).iloc[:,[0,1,2,3,4,7]]; df.columns=["t","o","h","l","c","qv"]
    df=df.astype(float).drop_duplicates("t").sort_values("t"); df=df[df.t<e]
    df.index=pd.to_datetime(df.t,unit="ms",utc=True); df=df.drop(columns="t")
    import os; d = os.environ.get("INTRADAY_DATA", "data/intraday/"); os.makedirs(d, exist_ok=True); df.to_pickle(f"{d}{sym}_5m.pkl"); print(sym,len(df),df.index[0],df.index[-1],flush=True)
for s in sys.argv[1:]: dl(s)
