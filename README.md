# Projet Micro-Service JEE — philosophes distribués

## En deux mots : que fait le programme ?

Le programme démarre cinq petits serveurs Spring Boot indépendants, un par
philosophe (`P1` à `P5`). Ils communiquent directement par HTTP : il n'y a pas
de superviseur central.

Chaque philosophe possède au départ le jeton — le droit exclusif — d'une
fourchette : P1 possède F1, P2 possède F2, etc. Quand un philosophe demande un
repas, il choisit deux fourchettes. Le programme échange les autorisations et
les jetons nécessaires, simule le repas, puis rend les jetons à leurs
propriétaires d'origine.

**Ouvrir la page web ne lance pas un repas automatiquement.** La page affiche
les traces du nœud local ; il faut envoyer une requête à `/api/eat` pour voir
une demande s'exécuter.

## Démarrage rapide avec Docker (recommandé)

Prérequis : Docker Desktop installé et démarré.

1. Ouvrir PowerShell dans le dossier du projet.
2. Démarrer les cinq philosophes :

   ```powershell
   docker compose up --build
   ```

3. Attendre que les services soient démarrés. Ils sont accessibles sur les
   ports `8081` à `8085` : par exemple, P1 sur http://localhost:8081/.
4. Dans un autre terminal, envoyer une demande de repas :

   ```powershell
   Invoke-RestMethod -Method Post -Uri 'http://localhost:8081/api/eat' `
     -ContentType 'application/json' `
     -Body '{"forkIds":[2,5],"durationMillis":1000}'
   ```

5. Actualiser http://localhost:8081/ pour voir les traces du repas de P1.

Pour arrêter les conteneurs, retourner dans le terminal Docker Compose et faire
`Ctrl+C`. Pour les supprimer ensuite, exécuter `docker compose down`.

## Démarrage local sous Windows, sans Docker

Prérequis : **JDK 21**. Le Maven Wrapper est fourni avec le projet.

Il faut lancer **cinq instances**. Une seule instance ne suffit pas : P1 attend
les autorisations des quatre autres philosophes. Si P2 à P5 ne sont pas démarrés,
une demande de repas échoue car leurs ports ne répondent pas.

1. Ouvrir cinq terminaux PowerShell dans le dossier du projet.
2. Dans le premier terminal, lancer P1 avec le bloc ci-dessous :

   ```powershell
   $env:PHILOSOPHER_ID = '1'
   $env:SERVER_PORT = '8081'
   $env:PHILOSOPHER_MEMBERS = '1=http://localhost:8081,2=http://localhost:8082,3=http://localhost:8083,4=http://localhost:8084,5=http://localhost:8085'
   .\mvnw.cmd spring-boot:run
   ```

3. Dans les quatre autres terminaux, coller le même bloc en remplaçant l'ID et
   le port par les valeurs du tableau. Garder les cinq terminaux ouverts :

   | Terminal | `PHILOSOPHER_ID` | `SERVER_PORT` |
   |---|---:|---:|
   | 1 | 1 | 8081 |
   | 2 | 2 | 8082 |
   | 3 | 3 | 8083 |
   | 4 | 4 | 8084 |
   | 5 | 5 | 8085 |

4. Attendre dans chaque terminal le message `Tomcat started`. Depuis un sixième
   terminal, envoyer la requête d'exemple dans la section précédente.

## Faire une demande de repas et comprendre le résultat

La demande doit contenir deux identifiants de fourchette différents, compris
entre `1` et `5`, et une durée de simulation entre `0` et `60000` millisecondes.
Exemple : demander F2 et F5 à P1 pendant une seconde :

```powershell
Invoke-RestMethod -Method Post -Uri 'http://localhost:8081/api/eat' `
  -ContentType 'application/json' `
  -Body '{"forkIds":[2,5],"durationMillis":1000}'
```

La réponse contient le philosophe, les deux fourchettes, le protocole utilisé,
le temps d'attente des autorisations et le temps du repas. Dans les traces, le
déroulement normal ressemble à ceci :

1. P1 diffuse une demande avec un horodatage logique.
2. P1 reçoit les autorisations des autres philosophes.
3. P1 reçoit les jetons F2 et F5.
4. P1 commence puis termine son repas.
5. P1 rend F2 et F5 à leurs propriétaires et libère les autorisations.

Les anciennes erreurs affichées sur le tableau de bord peuvent correspondre à
une demande faite avant le démarrage des cinq nœuds. Les nouvelles traces
permettent de vérifier le résultat de la demande suivante.

## Pages et API utiles

Les traces sont locales à chaque microservice : consulter le port correspondant
au philosophe.

| Adresse | Contenu |
|---|---|
| `http://localhost:8081/` | Tableau de bord et traces de P1 |
| `http://localhost:8082/` | Tableau de bord et traces de P2 |
| `http://localhost:8083/` | Tableau de bord et traces de P3 |
| `http://localhost:8084/` | Tableau de bord et traces de P4 |
| `http://localhost:8085/` | Tableau de bord et traces de P5 |
| `/api/status` | ID du philosophe, protocole et jetons détenus |
| `/api/requests` | Demandes horodatées mémorisées (mode jetons) |
| `/api/traces` | Traces locales au format JSON |
| `POST /api/eat` | Demander un repas |

## Comment fonctionne le protocole maison par jetons ?

Le mode par défaut (`PROTOCOL_MODE=token`) combine une exclusion mutuelle
distribuée inspirée de Ricart–Agrawala et des jetons de fourchettes :

1. Le demandeur crée une requête unique avec son identifiant et son horloge de
   Lamport, puis la diffuse par HTTP à tous les autres nœuds.
2. Chaque nœud mémorise les requêtes reçues et donne ou diffère son autorisation
   selon l'ordre `(horodatage, id philosophe)`.
3. Une fois toutes les autorisations reçues, le demandeur récupère les deux
   jetons auprès de leurs nœuds propriétaires.
4. Après le repas, les jetons retournent à leur origine. Les identifiants de
   transfert permettent de reconnaître les retransmissions.

Cette version utilise volontairement une autorisation globale : **un seul repas
peut être en cours à la fois**, même si deux demandes concernent des paires de
fourchettes disjointes. Cela évite qu'un philosophe conserve un jeton en
attendant l'autre et simplifie l'évitement de l'interblocage, au prix d'un débit
plus faible.

Avec une liste de membres fixe, des nœuds disponibles et des messages qui
finissent par être livrés, l'ordre Lamport/ID assure l'équité entre les demandes
actives et l'exclusion mutuelle. Un arrêt brutal pendant un transfert peut
toutefois bloquer le protocole maison : son état est conservé en mémoire. Les
endpoints `/internal/**` sont destinés à un réseau de confiance.

## 3.4 Comparaison avec un outil de coordination distribuée

Une seconde solution utilise Apache ZooKeeper et Curator. Pour activer ce mode
avec Docker Compose, définir la variable avant le démarrage :

```powershell
$env:PROTOCOL_MODE = 'zookeeper'
docker compose up --build
```

Chaque fourchette possède alors un verrou Curator sous
`/philosophers/forks/F{id}`. Les nœuds acquièrent les deux verrous par
identifiant croissant et les libèrent dans l'ordre inverse. Cela évite les
cycles d'attente et permet à des philosophes d'utiliser en même temps des paires
de fourchettes disjointes.

| Critère | Protocole maison + jetons | ZooKeeper + Curator |
|---|---|---|
| Coordination | Diffusion HTTP, horloges de Lamport, autorisations et transferts de jetons | Quorum ZooKeeper et verrous distribués par fourchette |
| Débit | Un repas à la fois dans cette version | Repas sur des fourchettes disjointes possibles |
| Complexité | Élevée : retransmission, déduplication et état des jetons à gérer | Plus faible côté application, mais ZooKeeper doit être exploité |
| Pannes | État en mémoire ; un arrêt pendant un transfert peut bloquer le cluster | Les verrous éphémères sont libérés à la perte de session ; disponibilité liée au quorum |
| Équité | Ordre `(horodatage Lamport, id)` si le cluster reste disponible | Files séquentielles Curator par fourchette |

ZooKeeper réduit le risque de verrou orphelin, mais ne supprime pas les limites
d'une partition réseau. Compose lance un seul serveur ZooKeeper pour la
démonstration ; un déploiement tolérant aux pannes demande un quorum d'au moins
trois nœuds ZooKeeper.

## Tests

Depuis la racine du projet, lancer :

```powershell
.\mvnw.cmd test
```

Les tests vérifient les demandes simultanées à cinq nœuds, les échanges et le
retour des jetons, ainsi que l'exclusion mutuelle par HTTP. Ils utilisent aussi
un ZooKeeper embarqué pour vérifier l'exclusion sur les fourchettes partagées et
le parallélisme sur des paires disjointes.