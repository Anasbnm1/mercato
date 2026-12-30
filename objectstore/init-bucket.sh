#!/bin/bash
# Execute par LocalStack des que S3 est pret.
awslocal s3 mb s3://mercato-bronze 2>/dev/null || true
awslocal s3 ls
echo "bucket mercato-bronze pret"
