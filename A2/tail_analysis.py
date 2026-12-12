import json
import pickle
import numpy as np
import matplotlib.pyplot as plt
from scipy import stats


def empirical_survival_function(x: np.ndarray):
    """
    Used for log-log survival plot. S(t)=P(X>=t) for positive x
    Returns x_unique (sorted),survival
    """
    x = x[np.isfinite(x) & (x> 0)]
    x_sort = np.sort(x)

    if x_sort.size == 0:
        return np.array([]), np.array([])
    
    n = len(x_sort)
    x_unique = np.unique(x_sort)
    idx = np.searchsorted(x_sort, x_unique, side="left")
    survival = (n-idx)/n
    return x_unique, survival



def powerlaw_mle(x: np.ndarray, xmin: float) -> float:
    """
    Return power-law MLE alpha (continuous) for x>= xmin through using alpha= 1+n/sum(log(x/xmin))
    """
    x = x[np.isfinite(x) & (x >= xmin)]
    if len(x) < 10:
        return float("nan")
    return 1.0+len(x)/np.sum(np.log(x/xmin))



def fit_loglog_survival(x: np.ndarray, xmin: float):
    """
    Fit log S(x) ~ a + b log x on x>=xmin.
    Returns slope, intercept, r^2.
    """
    x_support, s = empirical_survival_function(x)
    tail_mask = (x_support >= xmin) & (s > 0)
    x_support, s = x_support[tail_mask], s[tail_mask]

    if x_support.size < 10:
        return float("nan"), float("nan"), float("nan")

    logx = np.log(x_support)
    logy = np.log(s)
    slope, intercept, r_value, p_value, std_err = stats.linregress(logx, logy)
    return slope, intercept, r_value ** 2



def tail_classification(alpha_mle: float, r2: float) -> str:
    """
    Our group choose to distinguish heavy tail (power-law-like) if log-log survival is very linear,
      which indictaes its R^2 is very high (>0.95) and alpha is in a typical heavy-tail range, which
      is between 1.0 and 10.0 we choose.
    """
    if np.isfinite(r2) and r2 >= 0.95 and np.isfinite(alpha_mle) and 1.0 < alpha_mle < 10.0:
        return "heavy (power-law-like)"
    return "light (Gaussian/exponential-like)"



def visualization(coef: np.ndarray, out_png: str, xmin: float):
    """
    Save a figure:histogram of coefficients,Q-Q plot vs Normal,log-log survival plot for |coeff|
    """
    coef = coef[np.isfinite(coef)]
    fig = plt.figure(figsize=(15, 5))

    #Histogram with raw loadings
    ax1 = fig.add_subplot(1, 3, 1)
    ax1.hist(coef, bins=30)
    ax1.set_title("Histogram")
    ax1.set_xlabel("PCA loading value")
    ax1.set_ylabel("count")

    #Q-Q plot
    ax2 = fig.add_subplot(1, 3, 2)
    z = (coef - np.mean(coef)) / (np.std(coef) + 1e-12)
    stats.probplot(z, dist="norm", plot=ax2)
    ax2.set_title("Q–Q Plot vs Normal")

    #Log-log survival for |loadings|
    ax3 = fig.add_subplot(1, 3, 3)
    x_u, s = empirical_survival_function(np.abs(coef))
    ax3.plot(np.log(x_u), np.log(s))
    ax3.set_title("Log-Log Survival Plot")
    ax3.set_xlabel("log x")
    ax3.set_ylabel("log survival")

    #mark xmin
    if np.isfinite(xmin) and xmin > 0:
        ax3.axvline(np.log(xmin), linestyle="-.")
        ax3.text(np.log(xmin), ax3.get_ylim()[0], "  xmin", va="bottom")
    plt.tight_layout()
    fig.savefig(out_png, dpi=300)
    plt.close(fig)



def main():
    with open("pca_model.pkl", "rb") as f:
        model = pickle.load(f)

    eigenvectors = np.asarray(model["eigenvectors"])

    # pool loading values from eigenvectors
    coef = eigenvectors.ravel()
    coef = coef[np.isfinite(coef)]
    abs_coeffs = np.abs(coef)

    xmin_quantile = 0.95
    xmin = float(np.quantile(abs_coeffs, xmin_quantile))

    slope, intercept, r2 = fit_loglog_survival(abs_coeffs, xmin)
    alpha_mle = powerlaw_mle(abs_coeffs, xmin)

    x_tail = abs_coeffs[abs_coeffs >= xmin]
    classification = tail_classification(alpha_mle, r2)

    visualization(coef, "coefficient_distribution.png", xmin=xmin)

    report = {
        "inputs": {"pca_model_pkl": "pca_model.pkl", "xmin_quantile": xmin_quantile},
        "tail_definition": {
            "xmin": float(xmin),
            "n_tail": int(x_tail.size),
            "tail_fraction": float(x_tail.size / abs_coeffs.size),
        },
        "powerlaw_fit": {"alpha": float(alpha_mle), "r2": float(r2)},
        "classification": classification,
    }

    with open("tail_analysis_report.json", "w") as f:
        json.dump(report, f, indent=2)

if __name__ == "__main__":
    main()