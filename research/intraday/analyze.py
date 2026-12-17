import pandas as pd, numpy as np
pd.set_option("display.width", 250); pd.set_option("display.max_columns", 30)
g = pd.read_pickle("grid.pkl")
g = g[(g.dev_n >= 150)]
cols = ["fam", "tf", "p", "dev_sharpe", "dev_cagr", "ho_sharpe", "ho_cagr", "ho_maxdd", "ho_win", "ho_tpd", "ho_gross_bp", "ho_cost_bp", "ho_cost_share", "ho_hold_h"]
print("share of configs net-positive  dev / holdout, median gross bp/trade dev/ho, median cost bp")
print(g.groupby("fam").apply(lambda x: pd.Series(dict(n=len(x), dev_pos=(x.dev_cagr > 0).mean(), ho_pos=(x.ho_cagr > 0).mean(),
      dev_gross=x.dev_gross_bp.median(), ho_gross=x.ho_gross_bp.median(), cost=x.ho_cost_bp.median()))).round(2))
for fam, x in g.groupby("fam"):
    x = x.sort_values("dev_sharpe", ascending=False)
    print(f"\n== {fam}: top 5 by DEV sharpe (holdout shown) ==")
    print(x[cols].head(5).round(3).to_string(index=False))
    print(f"   top-10 by dev -> median holdout sharpe {x.ho_sharpe.head(10).median():.2f}, cagr {x.ho_cagr.head(10).median():.3f}")
    print(f"   best holdout in family (hindsight, not usable): {x.ho_sharpe.max():.2f}")
