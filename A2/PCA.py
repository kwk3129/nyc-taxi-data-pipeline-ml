
import dask.dataframe as dd
import dask.array as da
import numpy as np
import matplotlib.pyplot as plt
import pickle


df = dd.read_parquet("s3://dsc291-group9-taxi-output/output/")
hour_cols = [f"hour_{h}" for h in range(24)]
X = df[hour_cols]


X_da = X.to_dask_array(lengths=True).astype(np.float64)
col_means = da.nanmean(X_da, axis=0)
X_da = da.where(da.isnan(X_da), col_means, X_da)


n = X_da.shape[0]
mean = da.mean(X_da, axis=0)
X_centered = X_da - mean
cov = (X_centered.T @ X_centered) / n
cov = cov.compute()


eigenvalues, eigenvectors = np.linalg.eigh(cov)
idx = np.argsort(eigenvalues)[::-1]
eigenvalues = eigenvalues[idx]
eigenvectors = eigenvectors[:, idx]


var_ratio = eigenvalues / eigenvalues.sum()
plt.figure()
plt.plot(range(1, 25), var_ratio, 'o-')
plt.xlabel("Component")
plt.ylabel("Variance Explained Ratio")
plt.title("PCA Variance Explained")
plt.savefig("variance_explained.png")
print("Saved variance_explained.png")

model = {
    "eigenvectors": eigenvectors,
    "eigenvalues": eigenvalues,
}
with open("pca_model.pkl", "wb") as f:
    pickle.dump(model, f)
print("Saved pca_model.pkl")