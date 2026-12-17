set -euo pipefail

DATA_DIR="data"
ARCHIVE="ml-20m.zip"
URL="https://files.grouplens.org/datasets/movielens/ml-20m.zip"

mkdir -p "$DATA_DIR"
cd "$DATA_DIR"

if [ ! -f "ml-20m/ratings.csv" ]; then
  echo "Downloading MovieLens 20M..."
  curl -fLO "$URL"
  unzip -q "$ARCHIVE"
  rm "$ARCHIVE"
fi

test -f "ml-20m/ratings.csv"
test -f "ml-20m/README.html" || test -f "ml-20m/README.txt"
ls -lh "ml-20m/ratings.csv"
echo "Dataset ready in $DATA_DIR/ml-20m"