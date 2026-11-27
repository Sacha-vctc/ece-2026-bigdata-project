# Shared settings of the project. Source it in every terminal: source src/config.sh
export LAB_BUCKET_NAME="${KUBERNETES_NAMESPACE:?run this on the Onyxia vscode service}"
export PROJECT_PREFIX="bigdata_project"
export RAW_PREFIX="s3://$LAB_BUCKET_NAME/$PROJECT_PREFIX/raw/atp"
export PROCESSED_PREFIX="s3://$LAB_BUCKET_NAME/$PROJECT_PREFIX/processed"
export SEASONS="2019 2020 2021 2022 2023 2024"
export DATASET_URL="https://raw.githubusercontent.com/Aneeshers/tennis-sackmann-archive/main/atp"
export DATA_DIR="data/raw"

export POLARIS_URI="http://polaris:8181"
export POLARIS_CATALOG="$LAB_BUCKET_NAME"
export TRINO_HOST="trino" TRINO_PORT="8080" TRINO_USER="$LAB_BUCKET_NAME"
export ICEBERG_PACKAGE="org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
export AWS_S3_ENDPOINT="${AWS_S3_ENDPOINT:-s3.seaweedfs.adm.adaltas.cloud}"

# Short-lived S3 credentials of the default profile, refreshed from Onyxia (see README)
eval "$(aws configure export-credentials --profile default --format env)"
# Polaris principals created by the Polaris deployment (kept outside Git)
[ -f "$HOME/.polaris-credentials.env" ] && { set -a; . "$HOME/.polaris-credentials.env"; set +a; }
