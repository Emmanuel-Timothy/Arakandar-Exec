"""Stream one FX-Data year branch: ticks -> npz (t ms, bid, ask; unchanged quotes dropped) + 1m bid OHLC/spread parquet."""
import sys, io, tarfile, subprocess, os, time
import numpy as np, pandas as pd, pyarrow.csv as pc, pyarrow.compute as pcc
sym, y = sys.argv[1].split("-"); out = f"/tmp/fxd/out/{sym}_{y}"
if os.path.exists(out + ".npz"): sys.exit()
t0 = time.time(); bufs = []; n = 0
p = subprocess.Popen(["curl", "-sfL", "--retry", "3", f"https://codeload.github.com/FX-Data/FX-Data-{sym}-DS/tar.gz/refs/heads/{sym}-{y}"], stdout=subprocess.PIPE)
with tarfile.open(fileobj=p.stdout, mode="r|gz") as t:
    for m in t:
        if m.name.endswith("_ticks.csv") and m.size:
            bufs.append(t.extractfile(m).read()); n += 1
if p.wait(): sys.exit(f"{sym}-{y} download failed")
bufs.sort(key=lambda b: b[:23])
raw = b"".join(b if b.endswith(b"\n") else b + b"\n" for b in bufs); del bufs
tb = pc.read_csv(io.BytesIO(raw), read_options=pc.ReadOptions(column_names=["t", "b", "a", "x", "z"]), convert_options=pc.ConvertOptions(column_types={"t": "string", "b": "float64", "a": "float64"}, include_columns=["t", "b", "a"]))
del raw
s = pcc.replace_substring_regex(tb["t"], r"^(\d+)\.(\d+)\.(\d+) ", r"\1-\2-\3 ")
ts = s.cast("timestamp[ms]").to_numpy().astype("datetime64[ms]").astype("int64")
b, a = tb["b"].to_numpy(), tb["a"].to_numpy()
o = np.argsort(ts, kind="stable"); ts, b, a = ts[o], b[o], a[o]
k = np.r_[True, (np.diff(b) != 0) | (np.diff(a) != 0)] & (b > 0) & (a >= b); ts, b, a = ts[k], b[k], a[k]
np.savez(out + ".npz", t=ts, b=b, a=a)
d = pd.DataFrame({"m": (a + b) / 2, "s": a - b}, index=pd.to_datetime(ts, unit="ms"))
g = d.m.resample("1min").ohlc().dropna(); g["spread"] = d.s.resample("1min").mean(); g.to_parquet(out + "_1m.parquet")
print(sym, y, "files", n, "ticks", len(ts), g.index[0], g.index[-1], "px", b[0], "medspr", round(float(np.median(a - b)), 6), f"{time.time()-t0:.0f}s", flush=True)
