#!/usr/bin/env bash
# Test de panne : arrêt brutal du TaskManager (comme une machine qui tombe) pendant que le flux continue,
# puis contrôle des garanties « exactement une fois ».
# Lancement depuis la racine du projet : bash tests/failover.sh
set -euo pipefail
cd "$(dirname "$0")/.."

echo "1. Arrêt brutal du TaskManager (kill), le simulateur continue de publier…"
docker compose kill taskmanager
sleep 20

echo "2. Redémarrage du TaskManager : Flink relance les jobs depuis le dernier checkpoint…"
docker compose start taskmanager

echo "3. Attente du retour des deux jobs à l'état RUNNING…"
for i in $(seq 1 60); do
  running=$(curl -s http://localhost:8081/jobs/overview | grep -o '"state":"RUNNING"' | wc -l || true)
  [ "$running" -ge 2 ] && break
  sleep 3
done
echo "   ${running} job(s) actif(s). Rattrapage du retard pendant 30 s…"
sleep 30

echo "4. Contrôles :"
docker compose --profile test run --rm tests python exactly_once_check.py
