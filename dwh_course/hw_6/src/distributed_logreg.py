import argparse
import time
import yaml
import numpy as np
import pandas as pd
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.linalg import Vectors, VectorUDT

def sigmoid(z):
    return np.where(z >= 0, 1.0 / (1.0 + np.exp(-z)), np.exp(z) / (1.0 + np.exp(z)))

def compute_partition_stats(iterator, weights_broadcast, b_broadcast):
    w = np.array(weights_broadcast.value)
    b = b_broadcast.value
    
    sum_grad_w = np.zeros_like(w)
    sum_grad_b = 0.0
    sum_loss = 0.0
    count = 0
    
    for row in iterator:
        x = np.array(row['features'])
        y = row['label']
        
        z = np.dot(w, x) + b
        p = sigmoid(z)
        
        epsilon = 1e-15
        p_clipped = np.clip(p, epsilon, 1.0 - epsilon)
        loss = - (y * np.log(p_clipped) + (1.0 - y) * np.log(1.0 - p_clipped))
        
        error = p - y
        sum_grad_w += error * x
        sum_grad_b += error
        sum_loss += loss
        count += 1
        
    return (sum_grad_w, sum_grad_b, sum_loss, count)

def add_stats(a, b):
    return (a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3])

class DistributedLogisticRegression:
    def __init__(self, learning_rate=0.1, reg_lambda=0.01, max_iter=100, 
                 tolerance=1e-4, early_stopping_rounds=5):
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
        
        def predict_prob(x):
            z = np.dot(self.w, np.array(x)) + self.b
            return float(sigmoid(z))
        predict_udf = F.udf(predict_prob, F.DoubleType())
        
        def to_raw_pred(p):
            return Vectors.dense([1.0 - p, p])
        to_raw_udf = F.udf(to_raw_pred, VectorUDT())
        
        preds = df.withColumn("prob", predict_udf(F.col(features_col))) \
                  .withColumn("rawPrediction", to_raw_udf(F.col("prob")))
        
        evaluator = BinaryClassificationEvaluator(
            labelCol=label_col, rawPredictionCol="rawPrediction", metricName="areaUnderPR"
        )
        pr_auc = evaluator.evaluate(preds)
        
        return val_loss, pr_auc

    def fit(self, train_df, valid_df, features_col="features", label_col="label"):
        spark = train_df.sparkSession
        
        d = len(train_df.select(features_col).first()[0])
        self.w = np.zeros(d)
        self.b = 0.0
        
        best_val_loss = float('inf')
        patience_counter = 0
        
        train_df.cache()
        valid_df.cache()
        
        print(f"Starting training in Docker: d={d}, lr={self.lr}, reg={self.reg_lambda}")
        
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
            
            if np.any(np.isnan(sum_grad_w)) or np.any(np.isinf(sum_grad_w)) or \
               np.isnan(sum_grad_b) or np.isinf(sum_grad_b):
                print(f"[DIAGNOSTICS] NaN/Inf detected at iteration {iteration}. Stopping.")
                self.history.append({"iteration": iteration, "status": "NaN_Inf_Error"})
                break

            avg_grad_w = sum_grad_w / count
            avg_grad_b = sum_grad_b / count
            train_loss = sum_loss / count
            
            self.w = self.w - self.lr * (avg_grad_w + self.reg_lambda * self.w)
            self.b = self.b - self.lr * avg_grad_b
            
            val_loss, pr_auc = self._evaluate(valid_df, features_col, label_col)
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
    args = parser.parse_args()
    
    with open(args.config, 'r') as f:
        config = yaml.safe_load(f)
        
    spark = SparkSession.builder \
        .master("spark://spark-master:7077") \
        .appName("DistributedLogReg") \
        .getOrCreate()
        
    train_df = spark.read.parquet(config['data']['train_path'])
    valid_df = spark.read.parquet(config['data']['valid_path'])
    
    model = DistributedLogisticRegression(
        learning_rate=config['training']['learning_rate'],
        reg_lambda=config['training']['reg_lambda'],
        max_iter=config['training']['max_iter'],
        tolerance=config['training']['tolerance'],
        early_stopping_rounds=config['training']['early_stopping_rounds']
    )
    
    model.fit(train_df, valid_df, 
              features_col=config['data']['features_col'],
              label_col=config['data']['label_col'])
    
    history_df = model.get_history()
    os.makedirs(config['output']['results_dir'], exist_ok=True)
    output_path = os.path.join(config['output']['results_dir'], config['output']['log_file'])
    history_df.to_csv(output_path, index=False)
    print(f"History saved to {output_path}")