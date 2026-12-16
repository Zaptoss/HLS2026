#!/bin/sh
set -e

config=/run/adv-lab2/run.env
if [ -f "$config" ]; then
    while IFS='=' read -r key value; do
        case "$key" in
            RUN_ID|SOURCE_USER_ID|TARGET_USER_ID|VARIANT|UNITS|WORKERS)
                if ! printenv "$key" >/dev/null; then
                    export "$key=$value"
                fi
                ;;
        esac
    done < "$config"
fi

exec "$@"
