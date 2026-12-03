import pandas as pd
import matplotlib.pyplot as plt
import os

def main():
    csv_path = "results/experiments_data.csv"
    if not os.path.exists(csv_path):
        print(f"Error: {csv_path} not found. Run experiments.py first.")
        return

    df = pd.read_csv(csv_path)
    
    elbow_df = df[df["experiment"] == "elbow_curve"].copy()
    
    if elbow_df.empty:
        print("Error: No 'elbow_curve' data found in the CSV.")
        return

    os.makedirs("results/plots", exist_ok=True)

    for init_mode in ["random", "kmeans++"]:
        mode_df = elbow_df[elbow_df["init_mode"] == init_mode].sort_values("k")
        
        if mode_df.empty:
            print(f"Warning: No elbow data found for {init_mode}. Skipping.")
            continue

        k_values = mode_df["k"].tolist()
        wcss_values = mode_df["wcss"].tolist()

        plt.figure(figsize=(10, 6))
        
        plt.plot(k_values, wcss_values, marker='o', linestyle='-', color='b', linewidth=2, markersize=8)
        
        title_mode = "Random Initialization" if init_mode == "random" else "K-Means++ Initialization"
        plt.title(f"Elbow Curve ({title_mode})", fontsize=16)
        plt.xlabel("Number of Clusters (k)", fontsize=14)
        plt.ylabel("WCSS (Within-Cluster Sum of Squares)", fontsize=14)
        plt.xticks(k_values)
        plt.grid(True, linestyle='--', alpha=0.7)

        if 5 in k_values:
            elbow_wcss = mode_df[mode_df["k"] == 5]["wcss"].values[0]
            plt.scatter([5], [elbow_wcss], color='red', s=150, zorder=5, label='Chosen k=5')
            plt.legend()

        safe_mode_name = init_mode.replace('+', 'plus')
        plot_path = f"results/plots/elbow_{safe_mode_name}.png"
        plt.savefig(plot_path, dpi=300, bbox_inches='tight')
        print(f"Saved Elbow curve to {plot_path}")
        
        plt.close()

if __name__ == "__main__":
    main()