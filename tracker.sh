#!/bin/sh

if [ "$#" -ne 0 ]; then
    echo "Usage: $0"
    exit 1
fi

java -cp code Tracker
