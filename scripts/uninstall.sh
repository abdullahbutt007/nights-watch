#!/usr/bin/env bash
# Remove everything Night's Watch put on this machine, EXCEPT the code (the git repo stays intact).
#
#   make uninstall
#
# Lists what will go and how big it is, then asks before deleting anything:
#   - every container and data volume of the project (Kafka, the lakehouse, Spark checkpoints, Airflow)
#   - every Docker image it pulled or built
#   - the Python virtualenv, generated data and build caches inside the repo
# Bring it all back later with: make setup && make up && make dataset ...
set -eo pipefail   # (no -u: macOS ships bash 3.2, where empty arrays trip it)
cd "$(dirname "$0")/.."

COMPOSE=(docker compose --profile stream --profile batch)
BASE_IMAGES=("spark:3.5.8-java17-python3" "apache/airflow:3.3.2-python3.12")
LOCAL_PATHS=(.venv data dbt/target dbt/logs dbt/.user.yml .pytest_cache .ruff_cache)

bold() { printf '\033[1m%s\033[0m\n' "$1"; }

if ! docker info >/dev/null 2>&1; then
  echo "Docker isn't running. Start Docker Desktop first (it's needed to remove the images and volumes)."
  exit 1
fi

# Plain newline-separated lists rather than mapfile: macOS's bash 3.2 doesn't have it.
IMAGES=$({ "${COMPOSE[@]}" config --images 2>/dev/null; printf '%s\n' "${BASE_IMAGES[@]}"; } | sort -u)
VOLUMES=$(docker volume ls -q --filter label=com.docker.compose.project=nights-watch)

bold "Night's Watch uninstall: this will delete"
echo
bold "Docker images"
for img in $IMAGES; do
  size=$(docker image inspect "$img" --format '{{.Size}}' 2>/dev/null || true)
  if [ -n "$size" ]; then printf '  %-62s %6d MB\n' "$img" $((size / 1000000)); fi
done
echo
bold "Docker volumes (all data: Kafka topics, the lakehouse, checkpoints, Airflow history)"
if [ -z "$VOLUMES" ]; then echo "  (none)"; else while read -r v; do echo "  $v"; done <<< "$VOLUMES"; fi
echo
bold "Files inside the repo (generated, not code)"
for p in "${LOCAL_PATHS[@]}"; do
  if [ -e "$p" ]; then printf '  %-62s %8s\n' "$p" "$(du -sh "$p" 2>/dev/null | cut -f1)"; fi
done
pycache=$(find . -name __pycache__ -type d -not -path './.venv/*' | wc -l | tr -d ' ')
echo "  __pycache__ folders: $pycache"
echo
echo "Kept: all code, configs, docs and git history."
echo
read -r -p "Type 'yes' to delete all of the above: " answer
if [ "$answer" != "yes" ]; then echo "Nothing deleted."; exit 0; fi

echo; bold "Stopping and removing containers and volumes..."
"${COMPOSE[@]}" down --volumes --remove-orphans

bold "Removing images..."
for img in $IMAGES; do docker image rm "$img" >/dev/null 2>&1 && echo "  removed $img" || true; done

bold "Removing generated files..."
rm -rf "${LOCAL_PATHS[@]}"
find . -name __pycache__ -type d -not -path './.git/*' -prune -exec rm -rf {} +

echo
bold "Done. Night's Watch's containers, images, volumes and generated files are gone; the code is untouched."
echo "Docker may still hold build cache from the two custom images. To clear ALL unused build cache"
echo "(this affects every project, not just this one):   docker builder prune"
