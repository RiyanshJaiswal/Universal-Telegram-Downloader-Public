#!/bin/sh
set -eu

# Root-owned (0600) bind-mounted cookie secrets cannot be read by app.
# Stage only configured secret paths into private container-local files.
stage_cookie() {
    secret_name="$1"
    source_file="$2"
    target_file="$3"
    if [ -z "$source_file" ]; then
        return
    fi
    if [ ! -f "$source_file" ] || [ ! -r "$source_file" ]; then
        echo "Cannot read configured $secret_name mounted secret; check the source mount." >&2
        exit 1
    fi
    install -m 0600 -o app -g app -- "$source_file" "$target_file"
}

if [ "$(id -u)" -eq 0 ]; then
    # Root-owned directory is traversable but not writable by app.
    install -d -m 0711 -o root -g root /run/utd-cookie-secrets

    if [ -n "${X_COOKIES_FILE:-}" ]; then
        stage_cookie X_COOKIES_FILE "$X_COOKIES_FILE" /run/utd-cookie-secrets/x-cookies.txt
        export X_COOKIES_FILE=/run/utd-cookie-secrets/x-cookies.txt
    fi

    if [ -n "${THREADS_COOKIES_FILE:-}" ]; then
        stage_cookie THREADS_COOKIES_FILE "$THREADS_COOKIES_FILE" /run/utd-cookie-secrets/threads-cookies.txt
        export THREADS_COOKIES_FILE=/run/utd-cookie-secrets/threads-cookies.txt
    fi

    exec gosu app "$@"
fi

# For explicit --user overrides: that UID must read its own mounted cookies.
if [ -n "${X_COOKIES_FILE:-}" ] && [ ! -r "$X_COOKIES_FILE" ]; then
    echo "X_COOKIES_FILE is unreadable for the configured container UID." >&2
    exit 1
fi
if [ -n "${THREADS_COOKIES_FILE:-}" ] && [ ! -r "$THREADS_COOKIES_FILE" ]; then
    echo "THREADS_COOKIES_FILE is unreadable for the configured container UID." >&2
    exit 1
fi
exec "$@"
