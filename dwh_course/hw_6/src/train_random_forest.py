'''import os
import time
import yaml
import json
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.tuning import ParamGridBuilder
from sklearn.metrics import average_precision_score, roc_auc_score, log_loss, accuracy_score, precision_score, recall_score

def evaluate_model(preds_df, label_col="label"):
    scores = preds_df.select("probability").rdd.map(lambda r: float(r[0][1])).collect()
    labels = preds_df.select(label_col).rdd.map(lambda r: float(r[0])).collect()
    
    preds_binary = (pd.Series(scores) >= 0.5).astype(int)
    
    return {
        "PR_AUC": float(average_precision_score(labels, scores)),
        "ROC_AUC": float(roc_auc_score(labels, scores)),
        "LogLoss": float(log_loss(labels, scores)),
        "Accuracy": float(accuracy_score(labels, preds_binary)),
        "Precision": float(precision_score(labels, preds_binary, zero_division=0)),
        "Recall": float(recall_score(labels, preds_binary, zero_division=0))
    }

if __name__ == "__main__":
    with open("/app/configs/logreg.yaml", 'r') as f:
        config = yaml.safe_load(f)

    spark = SparkSession.builder \
        .master("spark://spark-master:7077") \
        .appName("RandomForest_Experiments") \
        .config("spark.driver.memory", "1g") \
        .config("spark.executor.memory", "1g") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
        .getOrCreate()

    train_df = spark.read.parquet(config['data']['train_path']).repartition(16)
    valid_df = spark.read.parquet(config['data']['valid_path']).repartition(16)
    test_df = spark.read.parquet(config['data']['test_path']).repartition(16)

    results_dir = "/app/results/rf"
    os.makedirs(results_dir, exist_ok=True)
    try:
        os.chmod(results_dir, 0o777)
    except:
        pass

    param_grid = [
        {"numTrees": 20, "maxDepth": 5,  "maxBins": 32, "featureSubsetStrategy": "sqrt"},
        {"numTrees": 20, "maxDepth": 10, "maxBins": 32, "featureSubsetStrategy": "sqrt"},
        {"numTrees": 50, "maxDepth": 5,  "maxBins": 32, "featureSubsetStrategy": "sqrt"},
        {"numTrees": 50, "maxDepth": 10, "maxBins": 32, "featureSubsetStrategy": "sqrt"},
        {"numTrees": 50, "maxDepth": 10, "maxBins": 64, "featureSubsetStrategy": "sqrt"},
        {"numTrees": 50, "maxDepth": 10, "maxBins": 32, "featureSubsetStrategy": "auto"},
    ]

    print(f"Starting grid search over {len(param_grid)} configurations...")
    
    experiments_results = []
    best_model = None
    best_model_metrics = None
    best_params = None
    best_pr_auc = -1.0

    for i, params in enumerate(param_grid):
        print("=" * 50)
        print(f"Config {i+1}/{len(param_grid)}: {params}")
        
        rf = RandomForestClassifier(
            labelCol="label",
            featuresCol="features",
            numTrees=params["numTrees"],
            maxDepth=params["maxDepth"],
            maxBins=params["maxBins"],
            featureSubsetStrategy=params["featureSubsetStrategy"],
            subsamplingRate=1.0,
            seed=42
        )

        t0 = time.time()
        model = rf.fit(train_df)
        train_time = time.time() - t0

        t0 = time.time()
        valid_preds = model.transform(valid_df)
        valid_pred_time = time.time() - t0
        
        val_metrics = evaluate_model(valid_preds)
        
        print(f"Train time: {train_time:.2f}s | Val PR-AUC: {val_metrics['PR_AUC']:.4f}")

        exp_result = {
            **params,
            "subsamplingRate": 1.0,
            "TrainTime": round(train_time, 2),
            "ValPredictTime": round(valid_pred_time, 2),
            **{f"Val_{k}": v for k, v in val_metrics.items()}
        }
        experiments_results.append(exp_result)

        if val_metrics["PR_AUC"] > best_pr_auc:
            best_pr_auc = val_metrics["PR_AUC"]
            best_model = model
            best_params = params

    pd.DataFrame(experiments_results).to_csv(os.path.join(results_dir, "grid_results.csv"), index=False)
    print(f"Saved grid results to {results_dir}/grid_results.csv")

    print("=" * 50)
    print(f"Evaluating best model on Test set...")
    print(f"Best params: {best_params}")
    
    t0 = time.time()
    test_preds = best_model.transform(test_df)
    test_pred_time = time.time() - t0
    
    test_metrics = evaluate_model(test_preds)

    importances = best_model.featureImportances.toArray().tolist()
    
    final_results = {
        "best_params": {
            **best_params, 
            "subsamplingRate": 1.0
        },
        "feature_importances": importances,
        "test_metrics": test_metrics,
        "test_predict_time": round(test_pred_time, 2),
        "train_time": round(train_time, 2)
    }

    with open(os.path.join(results_dir, "best_model_metrics.json"), 'w') as f:
        json.dump(final_results, f, indent=4)
        
    print(f"\nFinal Test Metrics: {test_metrics}")
    print(f"Saved final results to {results_dir}/best_model_metrics.json")
    print("=" * 50)

    spark.stop()'''



import os
import time
import yaml
import json
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.ml.classification import RandomForestClassifier
from sklearn.metrics import average_precision_score, roc_auc_score, log_loss, accuracy_score, precision_score, recall_score

def evaluate_model(preds_df, label_col="label"):
    """Считает все метрики на драйвере через sklearn (быстро и надежно)"""
    scores = preds_df.select("probability").rdd.map(lambda r: float(r[0][1])).collect()
    labels = preds_df.select(label_col).rdd.map(lambda r: float(r[0])).collect()
    
    preds_binary = (pd.Series(scores) >= 0.5).astype(int)
    
    return {
        "PR_AUC": float(average_precision_score(labels, scores)),
        "ROC_AUC": float(roc_auc_score(labels, scores)),
        "LogLoss": float(log_loss(labels, scores)),
        "Accuracy": float(accuracy_score(labels, preds_binary)),
        "Precision": float(precision_score(labels, preds_binary, zero_division=0)),
        "Recall": float(recall_score(labels, preds_binary, zero_division=0))
    }

if __name__ == "__main__":
    with open("/app/configs/logreg.yaml", 'r') as f:
        config = yaml.safe_load(f)

    spark = SparkSession.builder \
    .master("spark://spark-master:7077") \
    .appName("RF_Single_Config") \
    .config("spark.driver.memory", "1g") \
    .config("spark.executor.memory", "1g") \
    .config("spark.executor.memoryOverhead", "384m") \
    .getOrCreate()

    # Загружаем данные
    train_df = spark.read.parquet(config['data']['train_path']).repartition(16)
    valid_df = spark.read.parquet(config['data']['valid_path']).repartition(16)
    
    test_path = config['data'].get('test_path', config['data']['valid_path'])
    test_df = spark.read.parquet(test_path).repartition(16)

    results_dir = "/app/results/rf"
    os.makedirs(results_dir, exist_ok=True)
    try:
        os.chmod(results_dir, 0o777)
    except:
        pass

    # Выбранная лучшая конфигурация
    best_params = {
        "numTrees": 20, 
        "maxDepth": 5, 
        "maxBins": 32, 
        "featureSubsetStrategy": "sqrt"
    }

    print("=" * 50)
    print(f"Training chosen configuration: {best_params}")
    
    rf = RandomForestClassifier(
        labelCol="label",
        featuresCol="features",
        numTrees=best_params["numTrees"],
        maxDepth=best_params["maxDepth"],
        maxBins=best_params["maxBins"],
        featureSubsetStrategy=best_params["featureSubsetStrategy"],
        subsamplingRate=1.0,
        seed=42
    )

    # 1. Обучение
    t0 = time.time()
    model = rf.fit(train_df)
    train_time = time.time() - t0

    # 2. Оценка на валидации (чтобы сохранить в grid_results)
    t0 = time.time()
    valid_preds = model.transform(valid_df)
    val_pred_time = time.time() - t0
    val_metrics = evaluate_model(valid_preds)
    
    print(f"Train time: {train_time:.2f}s | Val PR-AUC: {val_metrics['PR_AUC']:.4f}")

    # Сохраняем результаты (одна строка)
    exp_result = {
        **best_params,
        "subsamplingRate": 1.0,
        "TrainTime": round(train_time, 2),
        "ValPredictTime": round(val_pred_time, 2),
        **{f"Val_{k}": v for k, v in val_metrics.items()}
    }
    pd.DataFrame([exp_result]).to_csv(os.path.join(results_dir, "grid_results.csv"), index=False)
    print(f"Saved single config result to {results_dir}/grid_results.csv")

    # 3. Финальная оценка на тесте
    print("=" * 50)
    print("Evaluating on Test set...")
    
    t0 = time.time()
    test_preds = model.transform(test_df)
    test_pred_time = time.time() - t0
    
    test_metrics = evaluate_model(test_preds)

    importances = model.featureImportances.toArray().tolist()
    
    final_results = {
        "best_params": {
            **best_params, 
            "subsamplingRate": 1.0
        },
        "feature_importances": importances,
        "test_metrics": test_metrics,
        "test_predict_time": round(test_pred_time, 2),
        "train_time": round(train_time, 2)
    }

    with open(os.path.join(results_dir, "best_model_metrics.json"), 'w') as f:
        json.dump(final_results, f, indent=4)
        
    print(f"\nFinal Test Metrics: {test_metrics}")
    print(f"Saved final results to {results_dir}/best_model_metrics.json")
    print("=" * 50)

    spark.stop()