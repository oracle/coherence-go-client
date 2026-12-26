#!/bin/bash

#
# Copyright (c) 2025, 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.
#

# $3 = true to enable TLS test

set -e

if [ $# -lt 2 ]; then
   echo "You must specify the dapr test directory and dapr dir to install to"
   exit 1
fi

TLS=false

if [ $# -eq 3 -a "$3" == "true" ]; then
  TLS=true
fi

DIR=`pwd`
DAPR_TEST_DIR=$1
DAPR_TEST_HOME=$2

mkdir -p "$DAPR_TEST_HOME"
DAPR_TEST_HOME=$(cd "$DAPR_TEST_HOME" && pwd)

echo "DAPR Test Dir:  $DAPR_TEST_DIR"
echo "DAPR Test Home: $DAPR_TEST_HOME"
echo "TLS:            $TLS"

echo "Install DAPR"
OS=`uname`

echo "Listing docker images"
docker ps

if [ "$OS" == "Linux" ]; then
   (
      version=1.19.1
      case "$(uname -m)" in
         x86_64|amd64)
            arch=amd64
            sha256=6e9a339d261e430e5914909cc4443572573c197c174c3e14504c34116831de3b
            ;;
         aarch64|arm64)
            arch=arm64
            sha256=b28bfa9a6aa6748e082bfcf97534fef68cae32a05f19c0b5c0dba8a70182a3d7
            ;;
         arm*)
            arch=arm
            sha256=63843702cc95c2de6b1271a6b3f2093765d88dbbc4c728196c932f9870c88980
            ;;
         *) echo "Unsupported architecture for Dapr CLI: $(uname -m)" >&2; exit 1 ;;
      esac
      archive="dapr_linux_${arch}.tar.gz"
      download_dir=$(mktemp -d)
      trap 'rm -rf "$download_dir"' EXIT
      cd "$download_dir"
      curl --proto '=https' --proto-redir '=https' -fsSLo "$archive" \
         "https://github.com/dapr/cli/releases/download/v${version}/${archive}"
      printf '%s  %s\n' "$sha256" "$archive" | sha256sum --check -
      tar -xzf "$archive" dapr
      mkdir -p "$DAPR_TEST_HOME/bin"
      install -m 0755 dapr "$DAPR_TEST_HOME/bin/dapr"
   )
   export PATH="$DAPR_TEST_HOME/bin:$PATH"
else
   echo "Assuming installed"
   type dapr
fi

curl --fail --fail-early --silent --show-error --retry 24 --retry-all-errors --retry-delay 5 \
   --max-time 5 http://127.0.0.1:6676/ready http://127.0.0.1:6677/ready > /dev/null

dapr init
dapr version
ls -l ~/.dapr

echo
echo "Cloning repositories..."
DAPR_VERSION=$(cd "$DAPR_TEST_DIR/my-dapr-app" && go list -m -f '{{.Version}}' github.com/dapr/dapr)
cd $DAPR_TEST_HOME
rm -rf dapr || true
git clone --branch "$DAPR_VERSION" --depth 1 https://github.com/dapr/dapr.git
cd dapr

# Test with the current go client
go mod edit -replace github.com/oracle/coherence-go-client/v2=../../../..

echo "Building dapr core..."
make modtidy-all
make DEBUG=1 build

export DAPR_DIST=$(echo dist/*/debug)
DAPR_HOME=$DAPR_TEST_HOME/dapr/$DAPR_DIST
DAPR_BIN=$DAPR_HOME/daprd

ls -l $DAPR_BIN

echo "Install $DAPR_BIN to ~/.dapr/bin"
cp $DAPR_BIN ~/.dapr/bin

echo "Running Test"

cd $DAPR_TEST_DIR/my-dapr-app

COMPONENTS=./components/
if [ "$TLS" == "true" ]; then
  COMPONENTS=./components-tls/
  echo "DIR = $DIR"
  pwd
  ls -l ../../utils/certs/guardians-ca.crt
fi

echo "Running DAPR with component $COMPONENTS"

dapr run --app-id myapp --resources-path $COMPONENTS --log-level debug -- go run -mod=readonly main.go

# Verify the caches
management_password=$(cat "$DAPR_TEST_DIR/../utils/.management-password")
curl --fail --silent --show-error --config - \
   http://127.0.0.1:30000/management/coherence/cluster/caches \
   <<< "user = \"integration-test:$management_password\""




