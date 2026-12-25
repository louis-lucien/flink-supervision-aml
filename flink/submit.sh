#!/usr/bin/env bash
# Soumet les jobs Flink SQL au cluster, une seule fois : un job déjà actif (même nom) n'est pas resoumis.
set -euo pipefail

JM="http://jobmanager:8081"
echo "Attente du JobManager…"
until wget -qO- "$JM/overview" >/dev/null 2>&1; do sleep 2; done
until wget -qO- "$JM/overview" | grep -Eq '"slots-total":[1-9]'; do sleep 2; done

for f in /opt/sql/01_ingestion.sql /opt/sql/02_detection.sql; do
  name=$(sed -n "s/^SET 'pipeline.name' = '\(.*\)';/\1/p" "$f")
  if wget -qO- "$JM/jobs/overview" | grep -Eq "\"name\":\"$name\",\"start-time\":[0-9]+,\"end-time\":-1"; then
    echo "Job « $name » déjà actif : non resoumis."
    continue
  fi
  echo "Soumission du job « $name »…"
  /opt/flink/bin/sql-client.sh -f "$f"
done
echo "Jobs soumis. Interface Flink : http://localhost:8081"
