#!/bin/sh
D=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
exec "$D/code/tracker" "$D/port.txt"
