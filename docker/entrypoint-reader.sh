#!/bin/sh
# Entrypoint for discord-reader-daemon.
#
# Docker file secrets are mounted root-owned and read-only, so the unprivileged
# daemon user cannot read them directly. This wrapper copies the credential (and
# optional chromium cookie seed) to the container's /tmp tmpfs (readable by the
# daemon user only) and then drops every privilege before exec'ing the daemon.
# If we are already unprivileged (for example with systemd credentials), nothing
# is copied and the daemon is exec'd as-is.
set -eu

if [ "$(id -u)" = "0" ]; then
    if [ -n "${DISCORD_TOKEN_FILE:-}" ] && [ -r "${DISCORD_TOKEN_FILE}" ]; then
        install -m 0400 -o 10001 -g 10001 -- "${DISCORD_TOKEN_FILE}" /tmp/discord_token
        export DISCORD_TOKEN_FILE=/tmp/discord_token
    fi

    # Stage DISCORD_COOKIES_FILE only when chromium transport is explicitly selected.
    # For rustls (or unset), leave staging skipped so the unprivileged daemon rejects
    # any misconfigured DISCORD_COOKIES_FILE cleanly.
    transport_lc=$(printf '%s' "${DISCORD_HTTP_TRANSPORT:-rustls}" | tr '[:upper:]' '[:lower:]' | tr -d '[:space:]')
    if [ "${transport_lc}" = "chromium" ] && [ -n "${DISCORD_COOKIES_FILE:-}" ]; then
        src="${DISCORD_COOKIES_FILE}"
        if [ -L "${src}" ]; then
            echo "entrypoint: DISCORD_COOKIES_FILE must not be a symlink" >&2
            exit 1
        fi
        if [ ! -f "${src}" ] || [ ! -r "${src}" ]; then
            echo "entrypoint: DISCORD_COOKIES_FILE must be a readable regular file" >&2
            exit 1
        fi
        if [ ! -s "${src}" ]; then
            echo "entrypoint: DISCORD_COOKIES_FILE must not be empty" >&2
            exit 1
        fi
        cookie_size=$(stat -c %s -- "${src}" 2>/dev/null || wc -c < "${src}")
        if [ "${cookie_size}" -gt 16384 ]; then
            echo "entrypoint: DISCORD_COOKIES_FILE exceeds 16384 byte limit" >&2
            exit 1
        fi
        rm -f /tmp/discord_cookies
        if ! install -m 0400 -o 10001 -g 10001 -- "${src}" /tmp/discord_cookies; then
            rm -f /tmp/discord_cookies
            echo "entrypoint: failed to stage DISCORD_COOKIES_FILE" >&2
            exit 1
        fi
        export DISCORD_COOKIES_FILE=/tmp/discord_cookies
    fi

    exec setpriv --reuid=10001 --regid=10001 --clear-groups "$@"
fi

exec "$@"
