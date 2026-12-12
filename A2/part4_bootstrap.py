import argparse
import json
import pickle
import numpy as np
import dask.dataframe as dd
import matplotlib.pyplot as plt
from scipy.spatial import procrustes

HOURS = [f"hour_{i}" for i in range(24)]

def pca_from_cov(X_np: np.ndarray):
    n = X_np.shape[0]
    mu = X_np.mean(axis=0)
    ExxT = (X_np.T @ X_np) / n
    cov = ExxT - np.outer(mu, mu)
    eigvals, eigvecs = np.linalg.eigh(cov)
    idx = np.argsort(eigvals)[::-1]
    return mu, eigvecs[:, idx], eigvals[idx]

def align_sign(components_b: np.ndarray, components0: np.ndarray, K: int):
    components_b = components_b.copy()
    for k in range(K):
        if np.dot(components_b[:, k], components0[:, k]) < 0:
            components_b[:, k] *= -1
    return components_b


def subspace_affinity(basis0: np.ndarray, basis_b: np.ndarray) -> float:
    M = basis0.T @ basis_b
    return float(np.linalg.norm(M, "fro")**2 / basis0.shape[1])

def get_procrustes_disparity(basis0: np.ndarray, basis_b: np.ndarray):
    _, _, disparity = procrustes(basis0, basis_b)
    return disparity

def load_X(parquet_path: str):
    ddf = dd.read_parquet(
    parquet_path,
    storage_options={"anon": True},)
    X = ddf[HOURS].astype("float64")
    col_means = X.mean(skipna=True).compute()
    X = X.fillna(col_means).compute().to_numpy()
    return X

def main(parquet_path, pkl_path, out_json, out_png, B, K, seed):
    rng = np.random.default_rng(seed)

    # load baseline PCA
    with open(pkl_path, "rb") as f:
        model = pickle.load(f)
    
    components0 = model["eigenvectors"]
    components0_k = components0[:, :K]
    # load data
    X = load_X(parquet_path)
    n = X.shape[0]

    affinities = np.empty(B)
    proc_dists = np.empty(B)
    corrs = np.empty((B, K))
    pc1_loadings = np.empty((B, 24))

    for b in range(B):
        idx = rng.integers(0, n, size=n)
        Xb = X[idx, :]

        _, components_b, _ = pca_from_cov(Xb)
        components_b = align_sign(components_b, components0, K)
        components_b_k = components_b[:, :K]
        
        affinities[b] = subspace_affinity(components0_k, components_b_k)
        proc_dists[b] = get_procrustes_disparity(components0_k, components_b_k)
        
        for k in range(K):
            corrs[b, k] = float(np.dot(components0_k[:, k], components_b_k[:, k]))
        
        pc1_loadings[b, :] = components_b_k[:, 0]

        if (b + 1) % max(1, B // 10) == 0:
            print(f"[{b+1}/{B}] done")

    # ---- plot ----
    fig = plt.figure(figsize=(12, 4))

    # band
    ax1 = plt.subplot(1, 2, 1)
    lo = np.quantile(pc1_loadings, 0.05, axis=0)
    hi = np.quantile(pc1_loadings, 0.95, axis=0)
    mid = components0_k[:, 0]
    x = np.arange(24)
    ax1.plot(x, mid, marker="o")
    ax1.fill_between(x, lo, hi, alpha=0.3)
    ax1.set_xticks(x)
    ax1.set_xticklabels(HOURS, rotation=45, ha="right")
    ax1.set_title("Bootstrap Band of PC1 Loadings (original with 5-95% band)")
    ax1.grid(True, alpha=0.3)

    # boxplot of correlations
    ax2 = plt.subplot(1, 2, 2)
    ax2.boxplot([corrs[:, k] for k in range(K)], labels=[f"PC{k+1}" for k in range(K)])
    ax2.axhline(0.95, color="red", linestyle="--", linewidth=1, alpha=0.8)
    ax2.set_title("Bootstrap Correlation vs Baseline (per component)")
    ax2.grid(True, alpha=0.3)

    plt.tight_layout()
    plt.savefig(out_png, dpi=200, bbox_inches="tight")

    # ---- report json ----
    report = {
        "B": int(B),
        "K": int(K),
        "seed": int(seed),
        "subspace_affinity": {
            "mean": float(affinities.mean()),
            "std": float(affinities.std()),
            "q05": float(np.quantile(affinities, 0.05)),
            "q95": float(np.quantile(affinities, 0.95)),
        },
        "procrustes_distance": {
            "mean": float(proc_dists.mean()),
            "std": float(proc_dists.std()),
            "q05": float(np.quantile(proc_dists, 0.05)),
            "q95": float(np.quantile(proc_dists, 0.95)),
        },
        "component_correlation": {
            f"PC{k+1}": {
                "mean": float(corrs[:, k].mean()),
                "std": float(corrs[:, k].std()),
                "q05": float(np.quantile(corrs[:, k], 0.05)),
                "q95": float(np.quantile(corrs[:, k], 0.95)),
            } for k in range(K)
        }
    }

    with open(out_json, "w") as f:
        json.dump(report, f, indent=2)

    print("Saved:", out_json)
    print("Saved:", out_png)

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet", default="s3://dsc291-group9-taxi-output/output/", help="S3 path")
    ap.add_argument("--pkl", default="pca_model.pkl", help="pca_model.pkl from Part 1")
    ap.add_argument("--out_json", default="bootstrap_stability_report.json")
    ap.add_argument("--out_png", default="eigenvector_stability.png")
    ap.add_argument("--B", type=int, default=200)
    ap.add_argument("--K", type=int, default=5)
    ap.add_argument("--seed", type=int, default=0)
    args = ap.parse_args()

    main(args.parquet, args.pkl, args.out_json, args.out_png, args.B, args.K, args.seed)




