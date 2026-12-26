#!/bin/bash

#
# Copyright (c) 2022, 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.
#
# Download Protoc

if [ $# -ne 1 ] ; then
   echo "Please supply tools directory"
   exit 1
fi

set -euo pipefail

tools_directory=$1
version=37.1

case "$(uname -s)-$(uname -m)" in
   Darwin-*) platform=osx-universal_binary ;;
   Linux-x86_64) platform=linux-x86_64 ;;
   Linux-aarch64|Linux-arm64) platform=linux-aarch_64 ;;
   *) echo "Unsupported platform for protoc: $(uname -s)-$(uname -m)" >&2; exit 1 ;;
esac

archive="protoc-${version}-${platform}.zip"
curl --proto '=https' --proto-redir '=https' -fL \
   -o "${tools_directory}/${archive}" "https://github.com/protocolbuffers/protobuf/releases/download/v${version}/${archive}"
unzip -od "${tools_directory}" "${tools_directory}/${archive}"
