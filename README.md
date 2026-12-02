# Le dîner des philosophes en microservices

Projet Master Informatique : du comportement naïf à l'exclusion mutuelle distribuée, avec ZooKeeper, une architecture
Master–Worker et une chaîne DevOps complète (Docker, Kafka, Kubernetes, CI/CD, supervision).

```mermaid
flowchart LR
  subgraph Philosophes["philosopher-service ×N (Spring Boot)"]
    P0((P0)) --- P1((P1)) --- P2((P2)) --- P3((P3)) --- P4((P4))
  end
  P0 & P1 & P2 & P3 & P4 -- "événements HUNGRY / EATING / DONE<br/>(horloge de Lamport)" --> K[(Kafka<br/>philo-events)]
  K --> M[monitor-service<br/>tableau de bord]
  P0 & P1 & P2 & P3 & P4 -. "§2 / §3.1 / §3.2 REST" .-> S[supervisor-service]
  P0 & P1 & P2 & P3 & P4 -. "§3.4 verrous" .-> Z[(ZooKeeper)]
  P0 <-. "§3.3 jetons (HTTP)" .-> P2
  P0 == "§5 Master → Workers" ==> P3
  Prom[Prometheus + Grafana] -. métriques .-> M & S & P0
```

## Modes (une partie de l'énoncé chacun)

| Mode | § | Principe |
|---|---|---|
| `GATE` | 1 | philosophes gâtés : aucune ressource partagée |
| `NAIVE` | 2 | superviseur naïf, fourchette par fourchette (« disponible ? » puis « prendre ») |
| `PAIR_NOLOCK` | 3.1 | les deux fourchettes en une requête, section critique **non** protégée |
| `PAIR_LOCK` | 3.2 | section critique verrouillée et équitable (tickets) |
| `TOKEN` | 3.3 | protocole distribué par jetons, sans superviseur (horloges de Lamport, reprise après crash) |
| `ZOOKEEPER` | 3.4 | verrous distribués Apache ZooKeeper / Curator |

**Le mode se change à chaud depuis le tableau de bord** (panneau « Mode de la table », scénario normal ou
défavorable) ou par l'API : `POST /api/mode?mode=TOKEN&scenario=defavorable` sur le moniteur. Le moniteur arrête
tous les philosophes, les fait basculer avec une nouvelle époque, réinitialise le superviseur et les compteurs, puis
relance tout le monde. Le choix est mémorisé, donc un philosophe redémarré reprend le mode en cours.

Le Master–Worker (§5 : degrés des nœuds et accessibilité dans un grand graphe) est disponible dans tous les modes
(`POST /master/degree`, `/master/reach`, `/master/benchmark` sur n'importe quel philosophe).

## Démarrage rapide

Guide pas à pas (installation, lancement avec ou sans Docker, problèmes courants) : [`LANCEMENT.md`](LANCEMENT.md).

Prérequis : Java 21 et Maven 3.9 ou plus récent. Docker et kubectl/kind sont nécessaires pour les déploiements.

```bash
mvn -B verify                       # compile + ~1000 tests unitaires et d'intégration (≈ 5 min)
mvn -B verify -Pdocker              # + tests Testcontainers (ZooKeeper et Kafka réels, nécessite Docker)
```

**Local, sans Docker** (Windows PowerShell). Le tableau de bord est sur http://localhost:8080 :
```powershell
.\scripts\run-local.ps1 -Mode TOKEN -Seconds 30
.\scripts\run-local.ps1 -Mode NAIVE -SupervisorLatencyMs 0 -Extra "--philo.think-min-ms=0","--philo.think-max-ms=0"   # interblocage
```

**Docker Compose** : Kafka, ZooKeeper, moniteur, superviseur, 5 philosophes, Prometheus et Grafana.
```bash
mvn -B package -DskipTests
MODE=TOKEN docker compose -f deploy/docker/docker-compose.yml up -d --build
# tableau de bord http://localhost:8080 · Prometheus http://localhost:9090 · Grafana http://localhost:3000
```

**Kubernetes (kind)** :
```bash
kind create cluster --name philo --config deploy/k8s/kind-config.yaml
for m in monitor-service supervisor-service philosopher-service; do
  docker build -f deploy/docker/Dockerfile --build-arg MODULE=$m -t philo/$m:1.0.0 .
  kind load docker-image philo/$m:1.0.0 --name philo
done
kubectl apply -k deploy/k8s
bash scripts/smoke-test.sh          # test de bout en bout, avec suppression d'un pod
# tableau de bord http://localhost:30080 · Prometheus http://localhost:30090
```

Pour changer de mode sous Kubernetes, modifier `PHILO_MODE` dans `deploy/k8s/config.yaml`, puis lancer
`kubectl apply -k deploy/k8s && kubectl -n philo rollout restart statefulset/philosopher`.

## Structure

```
common/               événements, horloge de Lamport, règles d'attribution des fourchettes
monitor-service/      collecte (HTTP + Kafka), historique, vérifications, tableau de bord
supervisor-service/   superviseur : naïf, sans verrou, avec verrou (+ détecteur de violations)
philosopher-service/  cycle de vie, stratégies (gâté, naïf, paires, jetons, ZooKeeper), Master–Worker, chaos
integration-tests/    vrais microservices démarrés ensemble : concurrence, pannes, ZooKeeper, Kafka, Master–Worker
deploy/docker         Dockerfile multi-étapes + docker-compose (Kafka, ZooKeeper, Prometheus, Grafana)
deploy/k8s            manifestes Kubernetes (StatefulSet, PVC, probes, PDB, Prometheus) + kustomize + kind
deploy/monitoring     Prometheus (règles d'alerte) et tableau de bord Grafana
docs/                 spécification TLA+ vérifiée par TLC
scripts/              lancement local, banc de performances, test de bout en bout
.github/              CI/CD GitHub Actions (tests, images GHCR, déploiement kind + panne) et Dependabot
```

## API principales

| Service | Points d'accès |
|---|---|
| moniteur | `GET /api/state`, `/api/history?philosopher=i`, `/api/meals`, `/api/violations`, `POST /api/events`, `/actuator/prometheus` |
| superviseur | `GET /forks`, `/forks/{f}/available`, `POST /forks/{f}/take`, `/forks/pair/acquire`, `/forks/pair-nolock/acquire`, `/forks/violations` |
| philosophe | `GET /philosopher`, `POST /philosopher/start`, `/stop`, `GET /token/state`, `POST /chaos?dropRate=&delayMs=&down=` |
| Master–Worker | `POST /master/degree?nodes=&edges=`, `/master/reach?source=&target=`, `/master/benchmark?sizes=&work=` |
