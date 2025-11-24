#!/bin/bash
set -e

rm -rf pb
mkdir -p pb

protoc -I=proto --go_out=paths=source_relative:pb --go-grpc_out=paths=source_relative:pb proto/2pc.proto
echo "Generated stubs"

go mod tidy
echo "Tidied dependencies"