import argparse
import time
import yaml
import numpy as np
import pandas as pd
import os
import json
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from sklearn.metrics import (
    average_precision_score, roc_auc_score, log_loss, 
    accuracy_score, precision_score, recall_score
)

def sigmoid(z):
    z = np.asarray(z, dtype=float)
    result = np.zeros_like(z, dtype=float)
    
    mask = z >= 0
    result[mask] = 1.0 / (1.0 + np.exp(-z[mask]))
    result[~mask] = np.exp(z[~mask]) / (1.0 + np.exp(z[~mask]))
    
    if result.ndim == 0:
        return float(result)
    return result
    
def compute_partition_stats(iterator, weights_broadcast, b_broadcast):
    w = np.array(weights_broadcast.value)
    b = b_broadcast.value
    
    X_list = []
    y_list = []
    
    for row in iterator:
        X_list.append(row['features'].toArray())
        y_list.append(row['label'])
        
    if not X_list:
        return (np.zeros_like(w), 0.0, 0.0, 0)
        
    X = np.array(X_list)
    y = np.array(y_list)
    
    z = np.dot(X, w) + b
    p = sigmoid(z)
    
    epsilon = 1e-15
    p_clipped = np.clip(p, epsilon, 1.0 - epsilon)
    loss = - (y * np.log(p_clipped) + (1.0 - y) * np.log(1.0 - p_clipped))
    
    error = p - y
    sum_grad_w = np.dot(error, X)
    sum_grad_b = np.sum(error)
    sum_loss = np.sum(loss)
    count = len(y)
    
    return (sum_grad_w, sum_grad_b, sum_loss, count)

def add_stats(a, b):
    return (a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3])

class DistributedLogisticRegression:
    def __init__(self, learning_rate=0.1, reg_lambda=0.01, max_iter=10, 
                 tolerance=1e-4, early_stopping_rounds=2):
        self.lr = learning_rate
        self.reg_lambda = reg_lambda
        self.max_iter = max_iter
        self.tolerance = tolerance
        self.early_stopping_rounds = early_stopping_rounds
        self.w = None
        self.b = None
        self.history = []

    def _evaluate(self, df, features_col, label_col):
        spark = df.sparkSession
        w_bc = spark.sparkContext.broadcast(self.w)
        b_bc = spark.sparkContext.broadcast(self.b)
        
        agg = df.rdd.mapPartitions(
            lambda it: [compute_partition_stats(it, w_bc, b_bc)]
        ).treeAggregate(
            (np.zeros_like(self.w), 0.0, 0.0, 0),
            add_stats,
            add_stats
        )
        val_loss = agg[2] / agg[3]
        
        def predict_partition(it):
            X_list = []
            y_list = []
            for row in it:
                X_list.append(row['features'].toArray())
                y_list.append(row['label'])
                
            if not X_list:
                return
                
            X = np.array(X_list)
            y = np.array(y_list)
            z = np.dot(X, self.w) + self.b
            p = sigmoid(z)
            yield (p.tolist(), y.tolist())
            
        results = df.rdd.mapPartitions(predict_partition).collect()
        
        all_scores = []
        all_labels = []
        for scores, labels in results:
            all_scores.extend(scores)
            all_labels.extend(labels)
            
        pr_auc = average_precision_score(all_labels, all_scores)
        
        w_bc.unpersist()
        b_bc.unpersist()
        
        return val_loss, pr_auc

    def fit(self, train_df, valid_df, features_col="features", label_col="label"):
        spark = train_df.sparkSession
        
        d = len(train_df.select(features_col).first()[0])
        self.w = np.zeros(d)
        self.b = 0.0
        
        best_val_loss = float('inf')
        patience_counter = 0
        
        train_df.persist(StorageLevel.MEMORY_AND_DISK)
        valid_df.persist(StorageLevel.MEMORY_AND_DISK)
        
        train_df.count()
        valid_df.count()
        
        print(f"Starting training: d={d}, lr={self.lr}, reg={self.reg_lambda}")
        
        for iteration in range(self.max_iter):
            start_time = time.time()
            
            w_bc = spark.sparkContext.broadcast(self.w)
            b_bc = spark.sparkContext.broadcast(self.b)
            
            aggregated = train_df.rdd.mapPartitions(
                lambda it: [compute_partition_stats(it, w_bc, b_bc)]
            ).treeAggregate(
                (np.zeros(d), 0.0, 0.0, 0),
                add_stats,
                add_stats
            )
            
            sum_grad_w, sum_grad_b, sum_loss, count = aggregated
            
            w_bc.unpersist()
            b_bc.unpersist()
            
            if np.any(np.isnan(sum_grad_w)) or np.any(np.isinf(sum_grad_w)) or \
               np.isnan(sum_grad_b) or np.isinf(sum_grad_b):
                print(f"[DIAGNOSTICS] NaN/Inf detected at iteration {iteration}. Stopping.")
                self.history.append({
                    "iteration": iteration,
                    "train_loss": np.nan,
                    "validation_loss": np.nan,
                    "PR-AUC": np.nan,
                    "elapsed_seconds": time.time() - start_time,
                    "status": "NaN_Inf_Error"
                })
                break

            avg_grad_w = sum_grad_w / count
            avg_grad_b = sum_grad_b / count
            train_loss = sum_loss / count
            
            self.w = self.w - self.lr * (avg_grad_w + self.reg_lambda * self.w)
            self.b = self.b - self.lr * avg_grad_b
            
            if iteration % 3 == 0 or iteration == self.max_iter - 1:
                val_loss, pr_auc = self._evaluate(valid_df, features_col, label_col)
            else:
                val_loss, pr_auc = float('nan'), float('nan')
                
            elapsed = time.time() - start_time
            
            log_entry = {
                "iteration": iteration,
                "train_loss": train_loss,
                "validation_loss": val_loss,
                "PR-AUC": pr_auc,
                "elapsed_seconds": elapsed
            }
            self.history.append(log_entry)
            print(f"Iter {iteration:03d} | Train Loss: {train_loss:.4f} | "
                  f"Val Loss: {val_loss:.4f} | PR-AUC: {pr_auc:.4f} | Time: {elapsed:.2f}s")
            
            if not np.isnan(val_loss):
                if val_loss < best_val_loss - self.tolerance:
                    best_val_loss = val_loss
                    patience_counter = 0
                else:
                    patience_counter += 1
                    if patience_counter >= self.early_stopping_rounds:
                        print(f"Early stopping at iteration {iteration}")
                        break

    def get_history(self):
        return pd.DataFrame(self.history)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--lr", type=float, help="Override learning rate")
    parser.add_argument("--reg", type=float, help="Override reg lambda")
    parser.add_argument("--output-dir", type=str, default=None, 
                        help="Directory to save results (overrides config)")
    args = parser.parse_args()
    
    with open(args.config, 'r') as f:
        config = yaml.safe_load(f)
        
    if args.lr is not None:
        config['training']['learning_rate'] = args.lr
    if args.reg is not None:
        config['training']['reg_lambda'] = args.reg

    results_dir = args.output_dir if args.output_dir is not None else config['output']['results_dir']

    spark = SparkSession.builder \
        .master("spark://spark-master:7077") \
        .appName("DistributedLogReg") \
        .config("spark.driver.memory", "1g") \
        .config("spark.executor.memory", "1g") \
        .config("spark.executor.memoryOverhead", "384m") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
        .getOrCreate()
        
    train_df = spark.read.parquet(config['data']['train_path']).repartition(16)
    valid_df = spark.read.parquet(config['data']['valid_path']).repartition(16)
    
    test_path = config['data'].get('test_path', config['data']['valid_path'])
    test_df = spark.read.parquet(test_path).repartition(16)
    
    model = DistributedLogisticRegression(
        learning_rate=float(config['training']['learning_rate']),
        reg_lambda=float(config['training']['reg_lambda']),
        max_iter=int(config['training']['max_iter']),
        tolerance=float(config['training']['tolerance']),
        early_stopping_rounds=int(config['training']['early_stopping_rounds'])
    )
    
    t0_fit = time.time()
    model.fit(train_df, valid_df, 
              features_col=config['data']['features_col'],
              label_col=config['data']['label_col'])
    fit_time = time.time() - t0_fit
    
    print("Evaluating on test set...")
    t0_pred = time.time()
    
    def test_predict(it):
        X_list, y_list = [], []
        for row in it:
            X_list.append(row['features'].toArray())
            y_list.append(row['label'])
        if X_list:
            X = np.array(X_list)
            y = np.array(y_list)
            z = np.dot(X, model.w) + model.b
            p = sigmoid(z)
            yield (p.tolist(), y.tolist())
            
    results = test_df.rdd.mapPartitions(test_predict).collect()
    
    all_scores = []
    all_labels = []
    for scores, labels in results:
        all_scores.extend(scores)
        all_labels.extend(labels)
        
    pred_time = time.time() - t0_pred
    
    all_scores = np.array(all_scores)
    all_labels = np.array(all_labels)
    preds_binary = (all_scores >= 0.5).astype(int)
    
    metrics = {
        "PR_AUC": float(average_precision_score(all_labels, all_scores)),
        "ROC_AUC": float(roc_auc_score(all_labels, all_scores)),
        "LogLoss": float(log_loss(all_labels, all_scores)),
        "Accuracy": float(accuracy_score(all_labels, preds_binary)),
        "Precision": float(precision_score(all_labels, preds_binary, zero_division=0)),
        "Recall": float(recall_score(all_labels, preds_binary, zero_division=0)),
        "TrainingTime": round(fit_time, 2),
        "PredictionTime": round(pred_time, 2),
        "LR": model.lr,
        "Reg": model.reg_lambda
    }
    
    os.makedirs(results_dir, exist_ok=True)
    try:
        os.chmod(results_dir, 0o777)
    except Exception:
        pass
        
    history_df = model.get_history()
    history_df.to_csv(os.path.join(results_dir, "learning_curve.csv"), index=False)
    print(f"Saved {os.path.join(results_dir, 'learning_curve.csv')}")
    
    with open(os.path.join(results_dir, "metrics.json"), 'w') as f:
        json.dump(metrics, f, indent=4)
    print(f"Saved {os.path.join(results_dir, 'metrics.json')}")
    
    pd.DataFrame([metrics]).to_csv(os.path.join(results_dir, "raw_measurements.csv"), index=False)
    print(f"Saved {os.path.join(results_dir, 'raw_measurements.csv')}")
    
    np.save(os.path.join(results_dir, "weights_w.npy"), model.w)
    np.save(os.path.join(results_dir, "weights_b.npy"), np.array([model.b]))
    
    print(f"All done! Results saved to {results_dir}")