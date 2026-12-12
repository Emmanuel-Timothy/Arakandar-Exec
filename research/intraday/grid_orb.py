from grid import *
if __name__ == "__main__":
    old = pd.read_pickle("grid.pkl"); old = old[old.fam != "orb"]
    cf = [c for c in configs() if c[0] == "orb"]
    with Pool(4) as pool: rows = pool.map(one, cf, chunksize=4)
    pd.concat([old, pd.DataFrame(rows)], ignore_index=True).to_pickle("grid.pkl"); print("done")
