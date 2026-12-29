#!/bin/bash
set -e

# Run the YADAMU Advanced Test Suite (DDL and vector) with full initialization
# This rebuilds images and runs initialization container

# Full initialization (rebuilds images, runs init container)
. /usr/local/bin/initializeTests.sh 2>&1 | tee "$LOG_DIR/advancedTests.log"

# Run advanced tests
/usr/local/bin/advancedTests.sh 2>&1 | tee -a "$LOG_DIR/advancedTests.log"
