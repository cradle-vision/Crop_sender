#!/usr/bin/env bash
# OTA helper: run through AGENT_UPDATE_CMD from an agent container, or on the store host.
# "compose up" stops the container it is run from before the new one is started, so from
# inside a container the recreate is handed to a separate one-off container.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

ENV_FILE="${AGENT_ENV_PATH:-$ROOT/.env}"
COMPOSE_FILE="${AGENT_COMPOSE_FILE:-$ROOT/docker-compose.yml}"
VERSION="${AGENT_VERSION:-${1:-}}"
IMAGE="${AGENT_IMAGE:-}"

UPDATER=crop-sender-updater

_dc() {
  local args=() f
  [[ -z "${UPD_PROJECT:-}" ]] || args+=(-p "$UPD_PROJECT" --project-directory "$UPD_DIR")
  local IFS=,
  for f in ${UPD_FILES:-$COMPOSE_FILE}; do args+=(-f "$f"); done
  unset IFS
  docker compose "${args[@]}" --env-file "$ENV_FILE" "$@"
}

# Rewrites the file in place. Inside the agent container .env is a single-file bind mount,
# which cannot be replaced by rename (sed -i fails with "Device or resource busy").
# An empty value removes the line.
_set_env_val() {
  local key="$1" value="$2" tmp
  tmp="$(mktemp)"
  ENV_KEY="$key" ENV_VAL="$value" awk '
    BEGIN { key = ENVIRON["ENV_KEY"]; val = ENVIRON["ENV_VAL"] }
    index($0, key "=") == 1 { if (!done && val != "") print key "=" val; done = 1; next }
    { print }
    END { if (!done && val != "") print key "=" val }
  ' "$ENV_FILE" > "$tmp"
  cat "$tmp" > "$ENV_FILE"
  rm -f "$tmp"
}

_restore_env() {
  _set_env_val AGENT_VERSION "${UPD_OLD_VERSION:-}"
  _set_env_val AGENT_IMAGE "${UPD_OLD_IMAGE:-}"
  unset AGENT_VERSION AGENT_IMAGE  # compose must read the restored .env
}

# "<container id> <restart count>" of a service, then whether it is up.
_state() {
  local cid
  cid="$(_dc ps -a -q "$1" | head -n1)"
  [[ -n "$cid" ]] || return 0
  docker inspect -f '{{.Id}} {{.RestartCount}} {{.State.Running}} {{.State.Restarting}}' "$cid"
}

# Every service that has to run is up and has not been restarted since the recreate.
_all_running() {
  local svc id count running restarting before
  sleep "${AGENT_UPDATE_SETTLE_SEC:-20}"
  for svc in $UPD_MUST_RUN; do
    read -r id count running restarting <<< "$(_state "$svc")" || true
    before="$(grep "^$svc $id " <<< "${UPD_BEFORE:-}" | awk '{print $3}' || true)"
    if [[ "${running:-}" != true || "${restarting:-}" != false || "${count:-}" != "${before:-0}" ]]; then
      echo "Service $svc is not running after the update" >&2
      return 1
    fi
  done
}

_recreate() {
  # shellcheck disable=SC2086  # service names, one word each
  _dc up -d --remove-orphans --pull never $UPD_SERVICES
}

_apply() {
  if _recreate && _all_running; then
    echo "Done."
    return 0
  fi
  echo "Update failed; going back to the previous images" >&2
  _restore_env
  local svc image_id image_ref
  while read -r svc image_id image_ref; do
    # The tag may now point at the new image (same tag pulled again, mediamtx:latest).
    [[ -z "$image_id" ]] || docker tag "$image_id" "$image_ref" 2>/dev/null || true
  done <<< "${UPD_OLD_IMAGES:-}"
  _recreate || echo "Rollback failed: run docker compose up -d on the store" >&2
  return 1
}

# Second stage, in the one-off container.
if [[ -n "${UPD_APPLY:-}" ]]; then
  ENV_FILE="$UPD_DIR/.env"
  _apply
  exit
fi

if [[ -z "$VERSION" ]]; then
  echo "Usage: AGENT_VERSION=v1.2.3 $0   OR   $0 v1.2.3" >&2
  exit 1
fi

if [[ -z "$IMAGE" ]]; then
  REPO="${AGENT_IMAGE_REPO:-ghcr.io/cradle-vision/crop-sender}"
  if [[ -f "$ENV_FILE" ]] && grep -q '^AGENT_IMAGE=' "$ENV_FILE" 2>/dev/null; then
    CURRENT_IMAGE="$(grep '^AGENT_IMAGE=' "$ENV_FILE" | head -n1 | cut -d= -f2-)"
    CURRENT_IMAGE="${CURRENT_IMAGE%\"}"
    CURRENT_IMAGE="${CURRENT_IMAGE#\"}"
    if [[ -n "$CURRENT_IMAGE" ]]; then
      IMAGE="${CURRENT_IMAGE%:*}:${VERSION}"
    fi
  fi
  IMAGE="${IMAGE:-${REPO}:${VERSION}}"
fi

# Where compose was started on the host, read from the running containers. Inside a
# container this checkout is /opt/crop_sender, and relative volumes must not resolve there.
_label() {
  docker inspect -f "{{index .Config.Labels \"com.docker.compose.$2\"}}" "$1" 2>/dev/null || true
}
UPD_PROJECT="" UPD_DIR="" UPD_FILES="" SELF_IMAGE=""
# A container that an earlier update recreated from inside carries this checkout's path
# instead of the host's, so one with another path is preferred.
SOURCE=""
for name in sender-crop streaming-agent; do
  dir="$(_label "$name" project.working_dir)"
  if [[ -n "$dir" && ( -z "$SOURCE" || "$UPD_DIR" == "$ROOT" ) ]]; then
    SOURCE="$name" UPD_DIR="$dir"
  fi
done
if [[ -n "$SOURCE" ]]; then
  UPD_PROJECT="$(_label "$SOURCE" project)"
  UPD_FILES="$(_label "$SOURCE" project.config_files)"
  SELF_IMAGE="$(docker inspect -f '{{.Image}}' "$SOURCE")"
fi

IN_CONTAINER="${AGENT_UPDATE_IN_CONTAINER:-}"
[[ -n "$IN_CONTAINER" ]] || { [[ -f /.dockerenv ]] && IN_CONTAINER=1 || IN_CONTAINER=0; }
if [[ "$IN_CONTAINER" == 1 ]]; then
  if [[ -z "$UPD_DIR" ]]; then
    echo "Cannot find the compose project of this store; nothing was changed" >&2
    exit 1
  fi
  if [[ "$(docker inspect -f '{{.State.Running}}' "$UPDATER" 2>/dev/null || true)" == true ]]; then
    echo "An update is already running" >&2
    exit 1
  fi
fi

touch "$ENV_FILE"
UPD_OLD_VERSION="$(grep -m1 '^AGENT_VERSION=' "$ENV_FILE" | cut -d= -f2- || true)"
UPD_OLD_IMAGE="$(grep -m1 '^AGENT_IMAGE=' "$ENV_FILE" | cut -d= -f2- || true)"
_set_env_val AGENT_VERSION "$VERSION"
if [[ -n "$IMAGE" ]]; then
  _set_env_val AGENT_IMAGE "$IMAGE"
fi

# Private GHCR: one org pull token (read:packages). Set via apply_env — not per-agent login.
_load_env_val() {
  local key="$1"
  if [[ -n "${!key:-}" ]]; then
    printf '%s' "${!key}"
    return
  fi
  [[ -f "$ENV_FILE" ]] || return 0
  local line
  line="$(grep -E "^${key}=" "$ENV_FILE" | head -n1 || true)"
  [[ -n "$line" ]] || return 0
  line="${line#*=}"
  line="${line%\"}"
  line="${line#\"}"
  printf '%s' "$line"
}

GHCR_TOKEN_VAL="$(_load_env_val GHCR_TOKEN)"
if [[ -z "$GHCR_TOKEN_VAL" ]]; then
  GHCR_TOKEN_VAL="$(_load_env_val GITHUB_TOKEN)"
fi
GHCR_USER_VAL="$(_load_env_val GHCR_USERNAME)"
if [[ -z "$GHCR_USER_VAL" ]]; then
  GHCR_USER_VAL="$(_load_env_val GITHUB_USERNAME)"
fi
GHCR_USER_VAL="${GHCR_USER_VAL:-token}"

if [[ -n "$GHCR_TOKEN_VAL" ]]; then
  echo "Logging in to ghcr.io as ${GHCR_USER_VAL}"
  printf '%s' "$GHCR_TOKEN_VAL" | docker login ghcr.io -u "$GHCR_USER_VAL" --password-stdin
fi

# This checkout's files are used to read and pull; the host paths are for the recreate.
HOST_PROJECT="$UPD_PROJECT" HOST_FILES="$UPD_FILES"
UPD_FILES=""
[[ "$IN_CONTAINER" == 1 ]] || UPD_FILES="$HOST_FILES"
[[ "$IN_CONTAINER" == 1 ]] && UPD_PROJECT="" || true

# Recreate everything that runs now (also services of a profile this shell does not have
# enabled, such as streaming-agent) and everything the compose file enables.
RUNNING=""
if [[ -n "$HOST_PROJECT" ]]; then
  RUNNING="$(docker ps --filter "label=com.docker.compose.project=$HOST_PROJECT" \
    --format '{{.Label "com.docker.compose.service"}}')"
fi
UPD_SERVICES="$(printf '%s\n' $RUNNING $(_dc config --services) | sort -u | tr '\n' ' ')"
UPD_MUST_RUN="$(printf '%s\n' $RUNNING sender-crop | sort -u | tr '\n' ' ')"

UPD_OLD_IMAGES="" UPD_BEFORE=""
for svc in $RUNNING; do
  cid="$(docker ps -q --filter "label=com.docker.compose.project=$HOST_PROJECT" \
    --filter "label=com.docker.compose.service=$svc" | head -n1)"
  [[ -n "$cid" ]] || continue
  UPD_OLD_IMAGES+="$svc $(docker inspect -f '{{.Image}} {{.Config.Image}}' "$cid")"$'\n'
  UPD_BEFORE+="$svc $(docker inspect -f '{{.Id}} {{.RestartCount}}' "$cid")"$'\n'
done

echo "Pulling store agent version=${VERSION} services=${UPD_SERVICES}"
# shellcheck disable=SC2086
if ! _dc pull $UPD_SERVICES; then
  echo "Pull failed; the running containers were not touched" >&2
  _restore_env
  exit 1
fi

UPD_PROJECT="$HOST_PROJECT" UPD_FILES="$HOST_FILES"
if [[ "$IN_CONTAINER" != 1 ]]; then
  [[ -n "$UPD_PROJECT" ]] || UPD_FILES=""
  _apply
  exit
fi

# The one-off container survives the recreate of this one. It is left behind for its log.
docker rm "$UPDATER" >/dev/null 2>&1 || true
export UPD_APPLY=1 UPD_PROJECT UPD_DIR UPD_FILES UPD_SERVICES UPD_MUST_RUN UPD_BEFORE \
  UPD_OLD_IMAGES UPD_OLD_VERSION UPD_OLD_IMAGE
if ! docker run -d --name "$UPDATER" --network none \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v /usr/bin/docker:/usr/bin/docker:ro \
  -v /usr/libexec/docker/cli-plugins:/usr/libexec/docker/cli-plugins:ro \
  -v "$UPD_DIR:$UPD_DIR" \
  -e UPD_APPLY -e UPD_PROJECT -e UPD_DIR -e UPD_FILES -e UPD_SERVICES -e UPD_MUST_RUN \
  -e UPD_BEFORE -e UPD_OLD_IMAGES -e UPD_OLD_VERSION -e UPD_OLD_IMAGE \
  -e AGENT_UPDATE_SETTLE_SEC \
  --entrypoint bash "$SELF_IMAGE" "$UPD_DIR/scripts/update-agent.sh" >/dev/null; then
  echo "Could not start the updater container; the running containers were not touched" >&2
  _restore_env
  exit 1
fi
# Reached to the end only if this container was not itself recreated.
code="$(docker wait "$UPDATER")"
docker logs "$UPDATER" 2>&1 | tail -n 30 >&2
[[ "$code" == 0 ]] || _restore_env
exit "$code"
