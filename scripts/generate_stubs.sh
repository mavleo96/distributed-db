#!/bin/bash
set -e

rm -rf pb
mkdir -p pb/bank pb/paxos pb/common

protoc -I=proto --go_out=paths=source_relative:pb/bank --go-grpc_out=paths=source_relative:pb/bank proto/bank.proto
protoc -I=proto --go_out=paths=source_relative:pb/paxos --go-grpc_out=paths=source_relative:pb/paxos proto/paxos.proto
protoc -I=proto --go_out=paths=source_relative:pb/common --go-grpc_out=paths=source_relative:pb/common proto/common.proto

echo "Generated stubs"

go mod tidy
echo "Tidied dependencies"