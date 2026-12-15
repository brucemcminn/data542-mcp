#!/usr/bin/env bash
# Build the container image and create or update the data542-mcp Lambda.
# Safe to run again: it updates what is already there.
set -euo pipefail
cd "$(dirname "$0")/.."

export AWS_PROFILE="${AWS_PROFILE:-claude-agent}" AWS_REGION=us-west-2 AWS_DEFAULT_REGION=us-west-2 AWS_PAGER=""
NAME=data542-mcp
ROLE=data542-mcp-lambda
CONCURRENCY=2

ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
REGISTRY="$ACCOUNT.dkr.ecr.$AWS_REGION.amazonaws.com"
TOPIC="arn:aws:sns:$AWS_REGION:$ACCOUNT:data542-alerts"
TAG=$(date -u +%Y%m%d%H%M%S)
IMAGE="$REGISTRY/$NAME:$TAG"

echo "== Image repository"
if ! aws ecr describe-repositories --repository-names "$NAME" >/dev/null 2>&1; then
  aws ecr create-repository --repository-name "$NAME" --query repository.repositoryUri --output text
fi
# Lambda pulls the image through this policy, so the execution role needs no ECR access.
aws ecr set-repository-policy --repository-name "$NAME" --query repositoryName --output text --policy-text "{
  \"Version\": \"2012-10-17\",
  \"Statement\": [{
    \"Sid\": \"LambdaPull\", \"Effect\": \"Allow\", \"Principal\": {\"Service\": \"lambda.amazonaws.com\"},
    \"Action\": [\"ecr:BatchGetImage\", \"ecr:GetDownloadUrlForLayer\"],
    \"Condition\": {\"ArnLike\": {\"aws:SourceArn\": \"arn:aws:lambda:$AWS_REGION:$ACCOUNT:function:$NAME\"}}}]}"
aws ecr put-lifecycle-policy --repository-name "$NAME" --query repositoryName --output text --lifecycle-policy-text \
  '{"rules":[{"rulePriority":1,"description":"Keep two images","selection":{"tagStatus":"any","countType":"imageCountMoreThan","countNumber":2},"action":{"type":"expire"}}]}'

echo "== Build and push $TAG"
aws ecr get-login-password | docker login --username AWS --password-stdin "$REGISTRY"
docker build --platform linux/arm64 --provenance=false -t "$IMAGE" .
docker push --quiet "$IMAGE"

echo "== Function"
if aws lambda get-function-configuration --function-name "$NAME" >/dev/null 2>&1; then
  aws lambda update-function-code --function-name "$NAME" --image-uri "$IMAGE" --query LastUpdateStatus --output text
else
  aws lambda create-function --function-name "$NAME" --package-type Image --code "ImageUri=$IMAGE" \
    --role "arn:aws:iam::$ACCOUNT:role/$ROLE" --architectures arm64 --memory-size 1024 --timeout 30 \
    --description "Read-only MCP server for the data542.com data lake" --query State --output text
  aws lambda wait function-active-v2 --function-name "$NAME"
fi
aws lambda wait function-updated-v2 --function-name "$NAME"

echo "== Alarms"
aws cloudwatch put-metric-alarm --alarm-name data542-mcp-errors \
  --alarm-description "The data542-mcp Lambda reported an error." \
  --namespace AWS/Lambda --metric-name Errors --dimensions Name=FunctionName,Value="$NAME" \
  --statistic Sum --period 300 --evaluation-periods 1 --threshold 0 --comparison-operator GreaterThanThreshold \
  --treat-missing-data notBreaching --alarm-actions "$TOPIC"
# 600 seconds of run time an hour, kept up all month, would cost about \$6 at 1 GB.
aws cloudwatch put-metric-alarm --alarm-name data542-mcp-high-usage \
  --alarm-description "The data542-mcp Lambda ran for more than 10 minutes in an hour. Someone may be flooding the public URL." \
  --namespace AWS/Lambda --metric-name Duration --dimensions Name=FunctionName,Value="$NAME" \
  --statistic Sum --period 3600 --evaluation-periods 1 --threshold 600000 --comparison-operator GreaterThanThreshold \
  --treat-missing-data notBreaching --alarm-actions "$TOPIC"

echo "== Reserved concurrency"
if ! aws lambda put-function-concurrency --function-name "$NAME" --reserved-concurrent-executions "$CONCURRENCY"; then
  echo "AWS refused the reservation. The account's concurrency limit is probably too low (see the README)."
  if [ "${ALLOW_NO_RESERVATION:-}" != "1" ]; then
    echo "Stopping before the public URL is created. Set ALLOW_NO_RESERVATION=1 to continue without it."
    exit 1
  fi
fi

echo "== Public URL"
if ! aws lambda get-function-url-config --function-name "$NAME" >/dev/null 2>&1; then
  aws lambda create-function-url-config --function-name "$NAME" --auth-type NONE --query FunctionUrl --output text
  # A public Function URL needs both permissions.
  aws lambda add-permission --function-name "$NAME" --statement-id PublicUrl --principal '*' \
    --action lambda:InvokeFunctionUrl --function-url-auth-type NONE --query Statement --output text
  aws lambda add-permission --function-name "$NAME" --statement-id PublicUrlInvoke --principal '*' \
    --action lambda:InvokeFunction --invoked-via-function-url --query Statement --output text
fi
echo "MCP endpoint: $(aws lambda get-function-url-config --function-name "$NAME" --query FunctionUrl --output text)mcp"
