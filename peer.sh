#!/bin/sh

if [ "$#" -ne 3 ]; then
    echo "Usage: $0 [IP] [PORT] [MIN ALIVE TIME]"
    exit 1
fi

java -cp code PeerLogic "$1" "$2" "$3"