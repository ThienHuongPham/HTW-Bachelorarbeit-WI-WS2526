#!/usr/bin/env bash

# Exit on error
set -e

# Path to the TPC-DS tool directory 
# If run the script with an argument then TPCDS_DIR will be set to that else ./tpcds-kit/tools
TPCDS_DIR="${1:-./tpcds-kit/tools}"
echo "Using TPC-DS tools directory: $TPCDS_DIR"

if [ ! -d "$TPCDS_DIR" ]; then
    echo "Error: Directory '$TPCDS_DIR' does not exist."
    exit 1
fi

cd "$TPCDS_DIR"

echo "Step 1: Copy Makefile.suite to Makefile"
cp Makefile.suite Makefile

echo "Step 2: Set OS = LINUX in Makefile"
sed -i 's/^OS *=.*/OS = LINUX/' Makefile

echo "Step 3: Build dbgen2 and qgen2"
make LINUX_CFLAGS="-g -Wall -fcommon"

echo "Build completed."

