#!/usr/bin/env bash
set -euo pipefail
MONITOR="${MONITOR:-http://localhost:30080}"
NS="${NS:-philo}"

stat() { curl -fsS "$MONITOR/api/state" | jq -r ".stats.$1"; }

attendre_repas() {
  for _ in $(seq 1 "$2"); do
    n=$(stat totalMeals 2>/dev/null || echo 0)
    [ "${n:-0}" -ge "$1" ] && { echo "repas observés : $n"; return 0; }
    sleep 1
  done
  echo "ECHEC : seulement ${n:-0} repas après $2 s"; return 1
}

echo "== 1. fonctionnement nominal"
attendre_repas 50 300
[ "$(stat violations)" = "0" ] || { echo "ECHEC : violations d'exclusion"; curl -s "$MONITOR/api/violations"; exit 1; }
[ "$(stat deadlockSuspected)" = "false" ] || { echo "ECHEC : interblocage"; exit 1; }

echo "== 2. panne : suppression du pod philosopher-2"
avant=$(stat totalMeals)
kubectl -n "$NS" delete pod philosopher-2 --wait=false
kubectl -n "$NS" wait --for=condition=Ready pod/philosopher-2 --timeout=300s
attendre_repas $((avant + 50)) 300
[ "$(stat violations)" = "0" ] || { echo "ECHEC : violations après la panne"; exit 1; }
echo "OK : $(stat totalMeals) repas, 0 violation, reprise après panne validée"
