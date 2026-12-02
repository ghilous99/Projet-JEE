# Lancer le projet

Ce guide explique comment faire tourner le projet sur un autre ordinateur, à partir de l'archive `philosophes.zip`.
Il y a deux façons de le lancer :

| | Avec Docker (recommandé) | Sans Docker |
|---|---|---|
| Ce qui tourne | tout : 5 philosophes, moniteur, superviseur, Kafka, ZooKeeper, Prometheus, Grafana | 5 philosophes, moniteur, superviseur |
| Modes disponibles | les 6 | tous sauf ZooKeeper (§3.4) |
| À installer | Java 21, Maven, Docker | Java 21, Maven |
| Système | Windows, macOS, Linux | Windows (script PowerShell) |

Dans les deux cas, le résultat est un **tableau de bord** dans le navigateur, sur http://localhost:8080.

---

## 1. Installer les prérequis

| Logiciel | Version | Vérifier dans un terminal | Où le trouver |
|---|---|---|---|
| Java (JDK) | 21 | `java -version` | https://adoptium.net (Temurin 21) |
| Maven | 3.9 ou plus récent | `mvn -version` | https://maven.apache.org/download.cgi |
| Docker | récent | `docker compose version` | Docker Desktop : https://www.docker.com/products/docker-desktop |

- `mvn -version` doit afficher **Java version: 21**. Si une autre version de Java apparaît, la variable
  d'environnement `JAVA_HOME` doit pointer vers le JDK 21.
- Docker n'est nécessaire que pour le lancement complet (partie 3A). Docker Desktop doit être **démarré**
  (icône de la baleine) avant de lancer les commandes.
- Prévoir environ 8 Go de RAM et 3 Go d'espace disque pour la version Docker.

## 2. Décompresser et compiler

1. Décompresser `philosophes.zip`. On obtient un dossier `philosophes`.
2. Ouvrir un terminal **dans ce dossier** : sous Windows, clic droit dans le dossier puis « Ouvrir dans le
   terminal », ou bien `cd` vers le dossier dans PowerShell.
3. Compiler :

```
mvn -B package -DskipTests
```

La première fois, Maven télécharge ses dépendances, ce qui prend quelques minutes. La commande doit se terminer par
**BUILD SUCCESS**. Elle produit les programmes dans les dossiers `*/target/`.

## 3A. Lancer avec Docker (tout le projet)

Toujours depuis le dossier `philosophes` :

```
docker compose -f deploy/docker/docker-compose.yml up -d --build
```

- La première fois, Docker télécharge les images (Kafka, ZooKeeper, Java…) et construit celles du projet : compter
  5 à 10 minutes. Les fois suivantes, c'est presque immédiat.
- Attendre **environ une minute** après la fin de la commande : Kafka démarre en dernier, et tant qu'il n'est pas
  prêt, le tableau de bord reste vide.
- Puis ouvrir **http://localhost:8080**.

Autres pages :

| Adresse | Contenu |
|---|---|
| http://localhost:8080 | tableau de bord du moniteur |
| http://localhost:9090 | Prometheus (métriques et alertes) |
| http://localhost:3000 | Grafana (graphiques), accessible sans mot de passe |

Le mode de départ est celui des jetons (§3.3). Pour démarrer directement dans un autre mode :

```
# Windows PowerShell
$env:MODE="PAIR_LOCK"; docker compose -f deploy/docker/docker-compose.yml up -d --build

# macOS / Linux
MODE=PAIR_LOCK docker compose -f deploy/docker/docker-compose.yml up -d --build
```

En pratique, ce n'est pas nécessaire : le mode se change depuis le tableau de bord (partie 4).

**Arrêter :**

```
docker compose -f deploy/docker/docker-compose.yml down        # arrête et supprime les conteneurs
docker compose -f deploy/docker/docker-compose.yml down -v     # idem, et efface aussi les données (repartir de zéro)
```

## 3B. Lancer sans Docker (Windows)

Après l'étape 2, dans PowerShell, depuis le dossier `philosophes` :

```
powershell -ExecutionPolicy Bypass -File scripts\run-local.ps1 -Mode TOKEN -Seconds 15 -Keep
```

- Le script démarre le moniteur, le superviseur et 5 philosophes (7 programmes Java en arrière-plan), observe
  15 secondes, affiche un bilan, puis laisse tout tourner grâce à `-Keep`.
- Ouvrir **http://localhost:8080**.
- `-Mode` accepte `GATE`, `NAIVE`, `PAIR_NOLOCK`, `PAIR_LOCK` et `TOKEN`. Le mode `ZOOKEEPER` demande un serveur
  ZooKeeper sur le port 2181 : utiliser plutôt la version Docker pour ce mode.
- Sans `-Keep`, tout s'arrête après le bilan.
- Les journaux de chaque programme sont dans `logs\<MODE>\`.

**Arrêter :** le script affiche à la fin la liste des PID. Pour tout arrêter d'un coup :

```
Get-Process java | Stop-Process
```

Attention : cette commande arrête **tous** les programmes Java de l'ordinateur.

## 4. Utiliser le tableau de bord

- **Choisir un mode** avec les onglets du haut, puis **choisir un scénario** et cliquer sur **Appliquer**. Le
  changement est immédiat, sans redémarrer quoi que ce soit.

  | Onglet | Ce qu'on observe |
  |---|---|
  | §1 Gâtés | aucune fourchette partagée : tout le monde mange, sans conflit |
  | §2 Superviseur naïf | en scénario **défavorable**, **interblocage** en une dizaine de secondes (bandeau rouge) |
  | §3.1 Sans verrou | en scénario **défavorable**, des centaines de **violations** (une fourchette tenue par deux) |
  | §3.2 Avec verrou | 0 violation, équité proche de 1 |
  | §3.3 Jetons | 0 violation, sans aucun superviseur |
  | §3.4 ZooKeeper | 0 violation (version Docker uniquement) |

- **Scénario** : « Normal » laisse les philosophes réfléchir longtemps, les conflits sont rares. « Défavorable » les
  rend affamés presque en permanence : c'est là que les failles des versions naïve et sans verrou apparaissent.
- **La table** : un philosophe vert mange, et un trait le relie à ses deux fourchettes. Un philosophe entouré en
  pointillés orange a faim.
- **Bilan** : repas servis, violations (avec leur source), équité (indice de Jain, 1 = parfait), reculs d'horloge.
- **Chronologie** : les repas des 60 dernières secondes, un trait par repas.

## 5. Lancer les tests

```
mvn -B verify
```

Cette commande compile et exécute environ 1 000 tests : tests unitaires, simulations du protocole à jetons, et tests
d'intégration qui démarrent de vrais microservices. Elle prend 5 à 10 minutes et doit se terminer par
**BUILD SUCCESS**. Elle n'a pas besoin de Docker.

## 6. En cas de problème

| Symptôme | Solution |
|---|---|
| `mvn` ou `java` : commande introuvable | Java ou Maven n'est pas installé, ou pas dans le `PATH` : fermer et rouvrir le terminal après l'installation. |
| Maven compile avec une autre version de Java | Régler `JAVA_HOME` sur le dossier du JDK 21, puis rouvrir le terminal. |
| `docker` : « cannot connect to the Docker daemon » | Docker Desktop n'est pas démarré. |
| `COPY ... -exec.jar: not found` pendant `docker compose` | L'étape 2 (`mvn -B package -DskipTests`) n'a pas été faite. |
| « port is already allocated » ou « address already in use » | Un autre programme utilise le port 8080 (ou 8090, 8100–8104, 9092…). L'arrêter, ou arrêter une ancienne exécution du projet (`docker compose ... down`, ou `Get-Process java \| Stop-Process`). |
| Le tableau de bord reste vide | Attendre une minute après le démarrage (Kafka). Sinon, voir les journaux : `docker compose -f deploy/docker/docker-compose.yml logs monitor`. |
| « l'exécution de scripts est désactivée sur ce système » | Lancer le script avec `powershell -ExecutionPolicy Bypass -File ...`, comme indiqué en 3B. |
| La page affiche une ancienne version | Recharger avec Ctrl+F5. |
| Tout semble bloqué ou incohérent | Repartir de zéro : `docker compose -f deploy/docker/docker-compose.yml down -v`, puis relancer la commande de la partie 3A. |

## Pour aller plus loin

- `README.md` : vue d'ensemble, déploiement sur Kubernetes, liste des API.
