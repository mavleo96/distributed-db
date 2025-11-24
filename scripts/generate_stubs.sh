#!/bin/bash
set -e

rm -rf pb
mkdir -p pb/bank

protoc -I=proto --go_out=paths=source_relative:pb/bank --go-grpc_out=paths=source_relative:pb/bank proto/bank.proto
echo "Generated stubs"

go mod tidy
echo "Tidied dependencies"