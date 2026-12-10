import os
import yaml
import numpy as np
from pyspark.sql import SparkSession
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from sklearn.metrics import average_precision_score, log_loss
import json

if __name__ == "__main__":
    # Загружаем конфиг
    with open("/app/configs/logreg.yaml", 'r') as f:
        config = yaml.safe_load(f)

    # Создаем SparkSession
    spark = SparkSession.builder \
        .master("spark://spark-master:7077") \
        .appName("SparkML_Control") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
        .getOrCreate()

    # Читаем данные
    train_df = spark.read.parquet(config['data']['train_path']).repartition(16)
    
    # Безопасно берем test_path (если нет, используем valid)
    test_path = config['data'].get('test_path', config['data']['valid_path'])
    test_df = spark.read.parquet(test_path).repartition(16)

    # 1. Обучение Spark ML LogisticRegression
    print("Training Spark ML LogisticRegression...")
    lr = LogisticRegression(
        featuresCol="features", 
        labelCol="label", 
        maxIter=20, 
        regParam=0.01,
        elasticNetParam=0.0  # Чистый L2
    )
    lr_model = lr.fit(train_df)

    # 2. Предсказания на тесте
    print("Evaluating on test set...")
    preds = lr_model.transform(test_df)
    
    # 3. Расчет PR-AUC через Spark ML
    evaluator_pr = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    )
    pr_auc = evaluator_pr.evaluate(preds)
    
    # 4. Расчет LogLoss через Sklearn (собираем вероятности на драйвер)
    # В Spark ML колонка "probability" — это Vector [P(y=0), P(y=1)]
    scores = preds.select("probability").rdd.map(lambda r: float(r[0][1])).collect()
    labels = preds.select("label").rdd.map(lambda r: float(r[0])).collect()
    
    sklearn_pr_auc = average_precision_score(labels, scores)
    sklearn_logloss = log_loss(labels, scores)
    
    # Вывод результатов
    print("=" * 50)
    print(f"Spark ML PR-AUC: {pr_auc:.4f}")
    print(f"Sklearn PR-AUC (по предсказаниям Spark): {sklearn_pr_auc:.4f}")
    print(f"Sklearn LogLoss (по предсказаниям Spark): {sklearn_logloss:.4f}")
    print("=" * 50)
    
    print("\nКоэффициенты Spark ML:")
    print("w:", lr_model.coefficients)
    print("b:", lr_model.intercept)
    
    # 5. Сохранение результатов в JSON
    results = {
        "spark_ml_pr_auc": float(pr_auc),
        "spark_ml_logloss": float(sklearn_logloss),
        "coefficients": lr_model.coefficients.toArray().tolist(),
        "intercept": float(lr_model.intercept)
    }
    
    results_dir = "/app/results"
    os.makedirs(results_dir, exist_ok=True)
    try:
        os.chmod(results_dir, 0o777)
    except Exception:
        pass
        
    output_path = os.path.join(results_dir, "spark_ml_control.json")
    with open(output_path, "w") as f:
        json.dump(results, f, indent=4)
        
    print(f"\nResults saved to {output_path}")
    spark.stop()