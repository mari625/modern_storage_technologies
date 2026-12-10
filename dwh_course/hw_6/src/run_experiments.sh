#!/bin/bash

set -e

mkdir -p results
mkdir -p results/configs
chmod 777 results
chmod 777 results/configs

echo "Starting experiments..."

for lr in 0.01 0.1 0.5; do
  for reg in 0.01 0.1; do
    CONFIG_DIR="/app/results/configs/lr${lr}_reg${reg}"
    
    echo "======================================================"
    echo "Running experiment: LR = $lr, REG = $reg"
    echo "Saving to: $CONFIG_DIR"
    echo "======================================================"
    
    docker exec -it spark-master spark-submit \
      --master spark://spark-master:7077 \
      /app/src/distributed_logreg.py \
      --config /app/configs/logreg.yaml \
      --lr $lr \
      --reg $reg \
      --output-dir $CONFIG_DIR
      
    echo "Finished experiment: LR = $lr, REG = $reg"
    echo ""
  done
done

