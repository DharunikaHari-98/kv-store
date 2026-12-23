#!/usr/bin/env bash
# Build, test, package. Needs only a JDK (17+).
set -euo pipefail
cd "$(dirname "$0")"
rm -rf out && mkdir -p out/classes out/test
javac -d out/classes src/main/java/kv/*.java
javac -cp out/classes -d out/test src/test/java/kv/*.java
java -cp out/classes:out/test kv.AllTests
printf 'Main-Class: kv.Main\n' > out/manifest.txt
jar cfm out/kv-store.jar out/manifest.txt -C out/classes .
echo "Built out/kv-store.jar"
