# solid-jobs-py

[![Build Status](https://github.com/nicolasva/solid-jobs-py/actions/workflows/ci.yml/badge.svg)](https://github.com/nicolasva/solid-jobs-py/actions/workflows/ci.yml)
[![PyPI version](https://img.shields.io/pypi/v/solid-jobs-py.svg)](https://pypi.org/project/solid-jobs-py/)
[![Downloads](https://img.shields.io/pypi/dm/solid-jobs-py.svg)](https://pypistats.org/packages/solid-jobs-py)
[![License: LGPL v3+](https://img.shields.io/pypi/l/solid-jobs-py.svg)](LICENSE.txt)
[![Documentation](https://img.shields.io/badge/docs-README-blue.svg)](https://github.com/nicolasva/solid-jobs-py#readme)

Port Python de [solid-jobs](https://github.com/nicolasva/solid-jobs) (Ruby), comme
[solid-jobs-node](https://github.com/nicolasva/solid-jobs-node) (Node.js) : jobs fiables sur Redis ou sur SolidEngine, au choix,
exécutés en parallélisme CPU réel par des **sous-interpréteurs Python** (PEP 684 / PEP 734, un GIL par interpréteur).

**Redis n'est pas recodé en Python.** Tout l'accès Redis passe par un processus compagnon Ruby
(*sidecar*) qui embarque la gemme [`solid-redis`](https://rubygems.org/gems/solid-redis). SolidEngine est appelé directement,
sans Ruby.

```
[ Processus Python ]
   |-- Subinterpreter 1 (GIL isolé) --\
   |-- Subinterpreter 2 (GIL isolé) --+--> Socket Unix (0600) --> Sidecar Ruby (solid-redis) --> Redis
   |-- Subinterpreter N (GIL isolé) --/        JSON lines
   |
   \-- ou, sans Redis ni Ruby --------> Socket Unix ou TCP ---> SolidEngine
```

## Prérequis

- Python >= 3.14 (`concurrent.interpreters`)
- Pour Redis : un serveur Redis, Ruby et `gem install solid-redis` (**>= 2.0**) ; `bundle install` fonctionne aussi via le `Gemfile`
- Pour SolidEngine : un serveur SolidEngine. Ni Redis ni Ruby ne sont alors nécessaires, voir
  [Redis ou SolidEngine](#redis-ou-solidengine)

## Installation

```sh
pip install .          # embarque solid_redis_gateway.rb
```

## Utilisation

```python
# myapp/jobs.py  (doit être importable par son nom de module dans les workers, pas __main__)
from solid_jobs import Task

class RecalculateAccount(Task, channel="critical", max_failures=10):
    def execute_task(self, account_id):
        ...

    @classmethod
    def retry_delay(cls, failure_count, error, envelope):
        return 5.0          # secondes, "drop", "archive" ou None (backoff par défaut)
```

```python
from myapp.jobs import RecalculateAccount

RecalculateAccount.enqueue(42)
RecalculateAccount.enqueue_many([[1], [2], [3]])
RecalculateAccount.enqueue_after(30, 42)
RecalculateAccount.schedule_at(datetime_or_timestamp, 42)
RecalculateAccount.with_options(channel="low").enqueue(42)
```

Exécuter les workers :

```sh
REDIS_URL=redis://127.0.0.1:6379/0 solid-jobs -r myapp.jobs -c 4 --channel critical,3 --channel default -t 25
```

Lancez-la sous un superviseur qui la relance quand elle échoue, par exemple systemd avec `Restart=on-failure` et `RestartSec=5` : voir
[Quand une partie du serveur s'arrête seule](#quand-une-partie-du-serveur-sarrête-seule).

Options : `-r/--require`, `-C/--config` (TOML ou JSON), `-c/--concurrency`, `--channel nom[,poids]`,
`-t/--timeout`, `--redis-url`, `--backend`, `--engine-url`, `--warm-*`. Signaux : `SIGTERM`/`SIGINT` arrêt gracieux (voir
[Arrêt](#arrêt)), `SIGTSTP` quiet, `SIGTTIN` dump des threads.

Variables d'environnement : `REDIS_URL`, `SOLID_ENGINE_URL`, `SOLID_JOBS_RUBY` (commande ruby, ex. `bundle exec ruby`),
`SOLID_JOBS_GATEWAY_SOCKET` (utiliser un sidecar déjà lancé).

Un texte coupé au milieu d'un emoji et des arguments imbriqués sur plus de 998 niveaux sont refusés à la publication : aucun worker
ne pourrait les relire.

Tests : `Task.execute(...)` exécute en ligne ; `with lab.testing("capture"):` capture au lieu d'écrire dans Redis.

## Redis ou SolidEngine

Vos tâches ne changent pas : c'est la configuration qui dit où les jobs sont rangés. Sans ces options, tout reste dans Redis.

```python
import solid_jobs

config = solid_jobs.configure()
config.backend = "solid_engine"
config.url = "unix:///var/run/solidengine.sock"      # ou "tcp://127.0.0.1:7777"
```

```sh
solid-jobs -r myapp.jobs --backend solid_engine --engine-url unix:///var/run/solidengine.sock
```

Avec SolidEngine seul, ni Redis ni Ruby ne sont nécessaires : aucun sidecar, aucun heartbeat, aucun scheduler ne démarre.

On peut aussi choisir **file par file**, pour faire tourner les deux côte à côte et migrer progressivement :

```python
config = solid_jobs.configure()
config.channels = ["critical", "default", "bulk"]
config.backends = {"engine": {"adapter": "solid_engine", "url": "unix:///var/run/solidengine.sock"}}
config.channel_backends = {"default": "engine", "bulk": "engine"}      # "critical" reste dans Redis
```

ou dans le fichier de configuration du serveur :

```toml
channels = ["critical", "default", "bulk"]

[backends.engine]
adapter = "solid_engine"
url = "unix:///var/run/solidengine.sock"

[channel_backends]
default = "engine"
bulk = "engine"
```

Le même serveur lance alors `concurrency` workers pour Redis et `concurrency` workers pour SolidEngine. Pour un seul backend, les
clés du fichier sont `backend` et `engine_url`.

Options d'un backend SolidEngine : `url`, `lease_ms` (30 000 ms : durée pendant laquelle un job est réservé ; elle est prolongée tant
que le job tourne), `timeout` (5 **secondes** par requête), `channel_ids` (`{"bulk": 12}`).

Un backend Redis peut aussi avoir sa propre `url`, pour publier vers un autre Redis. Un serveur ne lit que le sien, celui de
`redis_url` : l'autre Redis a besoin de ses propres serveurs. Si l'un de ses `channels` est dans un autre Redis, le serveur ne démarre pas
et dit pourquoi (`ConfigurationError`), au lieu de laisser ces jobs attendre pour toujours. S'il n'arrive pas à comparer les deux
adresses, il l'écrit dans les logs et démarre.

| | Redis | SolidEngine |
|---|---|---|
| Au moins une fois, réservation, nouvelles tentatives, planification | oui | oui |
| Récupération après un crash | oui (10 à 25 s sur le même hôte, environ une minute sinon) | oui (fin de la réservation, 30 s par défaut) |
| Limite des crashs | `max_crashes`, pour le seul job en cause | `max_failures + 1` essais, crashs et échecs ensemble |
| Pas de doublon pour un même identifiant de job | non | oui |
| `get_job`, `cancel` | non | oui |
| Archive des jobs abandonnés (`DiscardedTasks`), `IntegrityCheck`, compteurs | oui | non : le moteur garde lui-même ses jobs morts |
| Durabilité | réglage de Redis | réglage du serveur : `memory` (par défaut, tout est perdu à l'arrêt), `balanced` ou `strict` |

`backend.supports("get_job")` le dit au programme, et ce qu'un backend ne sait pas faire lève `NotSupported`.

À savoir avec SolidEngine :

- L'identifiant d'un job doit être un UUID (c'est le cas par défaut).
- Une file y est un numéro, calculé à partir de son nom (CRC32, comme en Ruby et en Node). Deux noms peuvent donner le même :
  en production, fixez-les avec `channel_ids`.
- Le moteur ne modifie pas un job rangé : `retry_channel` et les champs d'erreur (`exception_message`…) n'y existent pas, et
  `retry_within` compte à partir de la création du job. `"drop"` et `"archive"` terminent tous deux le job.
- **Un crash coûte un essai à chaque job que le serveur avait réservé.** Avec `max_failures = 0`, le premier les termine tous. Voir
  [Quand un job arrête son serveur à chaque fois](#quand-un-job-arrête-son-serveur-à-chaque-fois).

**Changer le backend d'une file ne déplace pas ses jobs.** Laissez un worker vider l'ancienne file, puis changez les programmes qui
publient, puis les workers. Les jobs planifiés et en attente de nouvelle tentative restent dans Redis : quand l'un d'eux arrive à
échéance alors que sa file est partie ailleurs, le scheduler le garde (événement `job.promotion_blocked`, un avertissement par
minute). `HeldTasks` les liste, et `requeue()` les publie au nouvel endroit :

```python
for task in list(solid_jobs.HeldTasks()):
    task.requeue()
```

## Quand la réponse de Redis se perd

Depuis `solid-redis` 2.0, une écriture dont la réponse n'est jamais arrivée n'est plus renvoyée en cachette : Redis l'a
peut-être exécutée. `enqueue` lève alors `RedisConnectionError` avec `error.outcome_unknown` à `True` : **le job est peut-être
enregistré**. Si vous le republiez, il peut tourner deux fois. Quand `outcome_unknown` vaut `False`, le job n'a pas été enregistré.
(`enqueue_many` publie par lots : une erreur ne concerne que le lot en cours, les précédents sont enregistrés.)

```python
try:
    RecalculateAccount.enqueue(42)
except solid_jobs.RedisConnectionError as error:
    if error.outcome_unknown:
        ...   # peut-être enregistré : vérifier, ou republier si le job supporte de tourner deux fois
```

`backends.SolidEngineConnectionError` a le même champ. Avec SolidEngine, republier **avec le même identifiant** ne crée pas de
doublon : `with_options(id=...)`.

Pour vos propres écritures, `idempotent_call` dit qu'une commande peut tourner deux fois ; elle est alors renvoyée d'elle-même :

```python
solid_jobs.config().redis_pool.idempotent_call("SET", "cle", "valeur")
```

Côté serveur, un job terminé n'est pas relancé parce que Redis était absent : son worker répète la confirmation jusqu'à ce que Redis
l'accepte, et ne prend pas d'autre job entre-temps.

## Garanties (identiques à la version Ruby)

Mêmes clés Redis (`solid_jobs:*`) et mêmes scripts Lua que la version 0.12.0 de Ruby, à l'octet près : réservation fiable (liste *claimed*
par worker), ack/requeue protégés par un jeton de claim (fencing), récupération des jobs d'un serveur disparu (voir plus bas),
retries avec backoff, archive des échecs, tâches planifiées, barrière de publication, `IntegrityCheck`.
Livraison **at-least-once**, jamais exactly-once : rendez vos jobs idempotents.

**Jobs planifiés** : le scheduler lit les jobs arrivés à échéance sans les retirer, puis les déplace un par un, chacun par un script
atomique. Une réponse perdue ou un serveur tué à ce moment n'en perd aucun.

**Quarantaine** : ce qui n'est pas un job (JSON coupé, `id` absent…) est mis de côté, octet pour octet, et n'empêche pas les autres
d'avancer. Cela vaut pour un job planifié, une entrée d'une file et une entrée de la liste d'un serveur disparu (`entry.source`) :

```python
for entry in solid_jobs.QuarantinedTasks():
    print(entry.reason, entry.raw)      # puis entry.requeue(envelope) ou entry.delete()
```

Les intercepteurs de publication s'exécutent quand le job est publié, pas une seconde fois quand il arrive à échéance.

**Workers** : une erreur de Redis (`LOADING` après un redémarrage, `READONLY`, `OOM`, droit ACL manquant), un `sys.exit()` dans un job ou
des arguments modifiés par le job n'arrêtent plus un worker. Un sidecar mort est relancé sur la même socket en une seconde.
Un worker qui s'arrête malgré tout n'est pas relancé : [le serveur le signale et s'arrête](#quand-une-partie-du-serveur-sarrête-seule).
Un job qui arrête son serveur à chaque fois finit parmi les jobs abandonnés :
[voir plus bas](#quand-un-job-arrête-son-serveur-à-chaque-fois).

**Options illisibles** : un job dont un autre programme a mal écrit `max_failures` ou `retry_within` n'est pas repris quand il échoue. Il part
dans les échecs, avec un avertissement.

**fork** (gunicorn avec `--preload`, `multiprocessing` en mode `fork`) : un processus enfant ouvre ses propres connexions.

## Quand un serveur disparaît

Chaque serveur écrit un signe de vie (*heartbeat*) toutes les 5 secondes, et Redis l'oublie après 60. Le scheduler de chaque serveur
regarde depuis combien de temps les autres se taisent. Il rend les jobs d'un serveur à leurs files quand :

- ce serveur se tait depuis 60 secondes ;
- ou depuis 15 secondes, soit trois signes de vie, et son processus n'est plus sur cet hôte.

Après un crash, les jobs reviennent donc en 10 à 25 secondes si un autre serveur tourne sur le même hôte, et en une minute environ sinon.
Un arrêt normal n'attend pas : le serveur rend lui-même ses jobs.

- **Seul Redis mesure le silence.** Les horloges des hôtes ne comptent pas.
- **Un serveur vérifie d'abord que les signes de vie arrivent.** Il ne juge les autres qu'une fois que les siens atteignent Redis depuis
  15 secondes. Et quand un signe de vie s'efface d'un coup, il lui laisse 15 secondes pour revenir : après une panne de Redis, ou son
  redémarrage sur une ancienne sauvegarde, tous les serveurs ont l'air morts pendant un instant.
- **Un serveur qui démarre** ne reprend que les jobs des serveurs disparus de son propre hôte. Son scheduler s'occupe des autres : si leur
  hôte a disparu depuis longtemps, leurs jobs reviennent 30 à 45 secondes après le démarrage.
- **Un job que Redis refuse de déplacer reste où il est**, par exemple quand la clé de sa file n'est pas une liste. Une erreur l'écrit dans
  les logs, au plus une fois par minute, et les autres jobs reviennent.

Le silence n'est pas une preuve. Un serveur encore vivant est pris pour mort, et ses jobs en cours tournent une seconde fois, quand :

- lui seul n'atteint plus Redis pendant plus de 60 secondes ;
- sa machine est suspendue plus de 60 secondes, puis repart ;
- il se tait plus de 15 secondes et partage son nom d'hôte avec un autre conteneur, qui ne voit pas son processus. Donnez à chaque
  conteneur son propre nom d'hôte : Docker et Kubernetes le font par défaut.

Aucun délai ne peut exclure ce second passage : rendez vos jobs idempotents.

## Arrêt

À `SIGTERM` ou `SIGINT`, tous les workers sont prévenus en même temps et partagent le même délai : `timeout` (25 s par défaut), puis
5 s. Les jobs en cours se terminent ; un job plus long est interrompu par `ExecutionHalt` et rendu à sa file. Le heartbeat s'arrête
en dernier : sans lui, un autre serveur reprendrait des jobs qui tournent encore ici.

`ExecutionHalt` arrive dans le code du job. Un `except Exception` trop large l'avale, et le job continue ; un appel natif bloquant la
retarde. Python ne sait pas arrêter un sous-interpréteur de force : si un worker ne se termine pas, la commande le signale et quitte avec le
statut 1, et un autre serveur reprendra son job. Dans votre propre programme, `server.stop()` renvoie l'état de chaque worker (`stopped`,
`crashed` ou `abandoned`), et `server.abandoned` liste ce qui n'a pas pu être arrêté.

Pendant l'arrêt, un autre signal est ignoré : `foreman`, par exemple, en envoie deux pour un seul Ctrl-C. Pour attendre moins longtemps,
réduisez `--timeout`.

Le sidecar et les processus chauds ignorent les signaux d'arrêt et se terminent avec le serveur : systemd, Heroku et Ctrl-C envoient le
signal à tous les processus à la fois, et les derniers jobs n'auraient plus pu être confirmés.

## Quand une partie du serveur s'arrête seule

Un serveur a des workers, un scheduler, un heartbeat, un thread qui lit les messages des workers et un autre qui surveille les sidecars.
Chacun travaille jusqu'à l'arrêt du serveur. S'il s'arrête avant, il a rencontré un défaut, et le serveur ne sait pas le remplacer. Depuis
la 0.4.0, le serveur ne continue plus sans lui :

- Une erreur `has ended by itself` donne dans les logs le nom de cette partie, la raison et le job en cours. L'événement `worker.degraded`
  part aussi (`component`, `error_class`, `error_message` et les identifiants du job).
- La commande `solid-jobs` s'arrête alors comme après `SIGTERM` : les autres jobs en cours ont leur délai. Elle se termine avec le statut 1.
- Le job de la partie arrêtée retourne dans sa file. Avec SolidEngine, il revient à la fin de son bail.

**Lancez la commande sous un superviseur qui la relance.** Avec systemd, `Restart=on-failure` et `RestartSec=5` : sans cette pause, systemd
abandonne après cinq démarrages en dix secondes. Avec Docker, une règle comme `on-failure`. Kubernetes le fait par défaut.

**Un programme qui lance lui-même un `Conductor`** doit regarder `server.running()` de temps en temps. Il devient faux dès qu'une partie s'est
arrêtée, et `server.degraded` donne son nom. Mais les autres travaillent jusqu'à l'appel de `stop()` : n'écrivez donc pas
`if server.running(): server.stop()`. L'instrumenteur peut aussi appeler `stop()` quand il reçoit `worker.degraded`. Après `stop()`, le même
`Conductor` peut démarrer à nouveau.

## Quand un job arrête son serveur à chaque fois

Un job peut appeler `os._exit()`, prendre toute la mémoire ou faire planter Python, par exemple dans une extension en C. Son serveur
s'arrête, un autre reprend le job, et cela recommence. Jusqu'à la 0.4.0, rien ne limitait cela dans Redis, et un long job qui tournait à côté
pouvait ne jamais se terminer. Depuis la 0.5.0, un job revient `max_crashes` fois, 3 par défaut. Au crash suivant, il part dans les jobs
abandonnés :

```python
config = solid_jobs.configure()
config.max_crashes = 3      # None : il revient à chaque fois, comme jusqu'à la 0.4.0

for task in solid_jobs.DiscardedTasks().locate("7ec33ed5-1b77-4bde-8960-bd77231f10ef"):
    print(task.envelope["exception_message"])   # « its server has ended 4 times while it was running »
    task.requeue()                              # ses crashs sont oubliés
```

Ce réglage se fait dans le programme, par exemple dans un module chargé avec `--require`.

**Pour un job que vous savez dangereux, choisissez le [Warm IPC Pool](#warm-ipc-pool-modes-dexécution)** (`execution_mode="warm"`). Il tourne
alors dans un processus à part. S'il l'arrête, c'est un échec ordinaire, que `max_failures` limite : le serveur et les autres jobs continuent.

**Un crash, c'est la fin d'un serveur, ou d'un de ses workers, pendant qu'il exécutait ce job.** Celui qui reprend le job compte ce crash, dans
le script qui déplace le job :

- Les crashs d'un job sont dans `solid_jobs:crashes:<id>`, un champ par réservation. Une réponse perdue, ou deux serveurs qui reprennent le
  même job, ne comptent qu'un crash. Redémarrer tous les serveurs n'y change rien.
- Redis les oublie 72 heures après le dernier, et quand le job est abandonné.
- La limite est celle du serveur qui exécutait le job.

**Un job n'est abandonné que s'il tournait seul à son dernier crash.** Redis ne sait pas lequel des jobs en cours a arrêté le serveur. Un job
qui a atteint la limite, et qui avait des voisins lors d'un de ces crashs, tourne donc seul la fois suivante :

- Le serveur qui le trouve ne prend pas d'autre job, laisse 60 secondes aux siens pour finir, puis l'exécute. Les logs disent
  `lets job … run alone`.
- S'il se termine bien, c'est tout. Si son serveur s'arrête, il est abandonné.
- Après 60 secondes, les autres workers reprennent. Si le serveur s'arrête plus tard, avec d'autres jobs, rien n'est décidé, et le job sera
  seul deux fois plus longtemps la fois suivante, 68 heures au plus.
- Deux jobs de ce genre ne tournent jamais ensemble sur un serveur : le second passe derrière les autres de sa file. Les autres serveurs
  continuent comme d'habitude.

Les voisins du job en cause ne sont donc pas abandonnés avec lui. Ils tournent seuls une fois, et se terminent.

**Ce qui ne compte pas**

| Ce qui s'est passé | Ce que devient le job |
|---|---|
| Le serveur devait s'arrêter, puis son processus a été tué avant la fin du job | Il revient. Le serveur avait marqué ses réservations (`stopping`) |
| Un autre worker s'est arrêté seul, et le serveur s'arrête pour cela | Il revient. Seul le job de cet autre worker compte, comme s'il avait tourné seul |
| Le serveur était coupé de Redis ou suspendu, et continue | Le crash compte quand un autre serveur reprend le job. Le premier le retire quand il finit le sien |
| Le job était seulement réservé, derrière un autre (`--prefetch` de Node.js) | Il revient |
| Un programme prend lui-même des jobs, avec `backend.claim` | Ils reviennent. Un tel programme n'a pas de signe de vie, et semble mort pendant qu'il travaille |

**Ce que Redis ne distingue pas d'un crash du job.** Tout cela compte pour les jobs en cours. Un job dont c'est le dernier crash, et qui était
seul, est abandonné à tort. Ses données sont gardées : republiez-le.

| Ce qui s'est passé | Remarque |
|---|---|
| La machine est perdue, quelqu'un envoie `SIGKILL`, ou le système arrête le serveur parce qu'un autre processus prend la mémoire | Pour un long job, il en faut quatre, à moins de 72 heures les uns des autres |
| Un serveur s'arrête sans cesse pour une raison à lui, par exemple une version défectueuse | Réparez-le, puis republiez les jobs. `max_crashes = None` l'évite, mais alors rien n'est compté |
| Un job précédent a laissé un thread ou de la mémoire, et c'est cela qui arrête le serveur | Les jobs en cours paient pour lui |
| Le job venait de finir : sa confirmation part avec la réservation suivante | Il compte comme en cours, et tourne une seconde fois |
| Le serveur devait s'arrêter alors que Redis ne répondait pas | Il ne peut pas marquer ses réservations. Les logs disent `could not tell Redis that this server stops` |
| Le serveur a pris le job au moment même de l'arrêt | La marque peut arriver trop tôt |
| Le serveur est coupé de Redis plus de 60 secondes, alors qu'il exécute seul un job qui a déjà atteint la limite | Le job est abandonné alors qu'il continue. Sa confirmation est ensuite refusée, et les logs le disent |
| Redis redémarre sur une ancienne copie | Les crashs depuis cette copie sont oubliés, comme tout le reste |

**Ce qui est gardé.** Le job est dans `DiscardedTasks` tel qu'il a été publié, avec `exception_type` (`SolidJobs::TooManyCrashes`),
`exception_message` et `crash_count`. `requeue()` le republie, et son compte repart de zéro. Une erreur dans les logs donne son identifiant.
`after_final_failure` n'est pas appelé : le code de l'application est peut-être ce qui arrête les serveurs.

**Les événements.** `job.crashed` arrive à chaque crash, avec `crashes`, `max_crashes`, `jobs_in_progress` (combien de jobs ont pu en être la
cause) et `abandoned`. `node_id` est le serveur qui s'est arrêté, `reservation_id` et `attempt` sont ceux de la réservation. Puis vient
`job.recovered`, ou `job.dead` avec `error_class` et `error_message`.

**Avec SolidEngine**, c'est le moteur qui compte, et autrement. Chaque réservation est un essai, qu'elle finisse par un échec ou par un crash,
et un job est mort après `max_failures + 1` essais, 26 par défaut. Le moteur ne sait pas quel job est en cause : un crash coûte un essai à tous
les jobs que le serveur avait réservés. Il n'émet pas `job.dead` dans ces cas. Sur un serveur qui exécute aussi des jobs de SolidEngine, l'un
d'eux est peut-être en cause : un job de Redis n'y est abandonné qu'après sept crashs de plus.

**Plusieurs versions en même temps.** Elles se comprennent, aussi d'un langage à l'autre. Un serveur plus ancien ne compte rien et ne laisse
aucun job tourner seul : la limite n'a tout son effet qu'une fois tous les serveurs à jour. Et quand un ancien serveur reprend une partie des
jobs d'un nouveau qui a planté, les autres ont l'air d'avoir tourné seuls.

**Droits Redis.** Si l'utilisateur Redis du serveur est limité (ACL), permettez-lui les clés `solid_jobs:crashes:*`. Sans elles, les jobs
reviennent sans limite, et les logs le disent. Si ses commandes sont permises une à une, il lui faut aussi `HGETALL`, `HLEN`, `HVALS`,
`HEXISTS` et `PEXPIRE` : sans elles, les jobs d'un serveur qui a planté ne reviennent pas.

## Protocole du sidecar

Une requête JSON par ligne, une réponse par ligne :

```
{"command": "RPOP", "args": ["queue"]}      -> {"status": "OK", "data": ...}
{"pipeline": [["SET","a",1],["INCR","a"]]}  -> {"status": "OK", "data": [...]}
erreur                                      -> {"status": "ERROR", "error": {"class": "...", "message": "...", "outcome_unknown": true}}
```

- `"idempotent": true` : la commande peut tourner deux fois, elle est renvoyée si sa réponse se perd. Dans un pipeline, une telle commande
  s'écrit `{"command": "SET", "args": ["a", 1], "idempotent": true}`.
- `"outcome_unknown": true` : Redis a peut-être exécuté la commande.
- Des octets qui ne sont pas de l'UTF-8 s'écrivent `{"base64": "..."}` ; avec `"exact": true`, ils reviennent sous cette forme.
- Une ligne fait au plus 64 Mio ; au-delà, le sidecar répond par une erreur et ferme la connexion.

Un thread et un client `SolidRedis::Client` par connexion. Socket créée en `0600` dans un répertoire `0700`.
Le sidecar s'arrête quand le parent meurt (EOF sur stdin). Le client et le sidecar vont ensemble : un sidecar lancé à part
(`SOLID_JOBS_GATEWAY_SOCKET`) doit avoir la même version.

## Écarts par rapport au RFC

- `require "solid_redis"` (et non `solid-redis`) ; `SolidRedis.execute` n'existe pas : le sidecar utilise l'API réelle
  `SolidRedis.config(url:).new_client` + `call_v` / `pipelined`.
- Gateway multi-thread (une connexion = un thread) au lieu d'une boucle `accept` série, sinon un worker bloquerait les autres.
- Réservation via scripts Lua (`EVALSHA`) et non un simple `RPOP`.

## Volontairement non porté

Adaptateurs Rails/ActiveJob, code spécifique Ractor, télémétrie SolidTrace (`observations.rb`).
Les hooks d'instrumentation des jobs sont conservés (l'instrumenteur doit être une classe sans argument).
`HeldTasks`, `QuarantinedTasks`, `Counters` et `IntegrityCheck` ne lisent que Redis.

## Benchmark : Celery vs solid-jobs-py

Environnement : Python 3.14.7, 12 CPU logiques (Apple Silicon), Celery 5.6.3, solid-jobs-py 0.1.0 + sidecar Ruby `solid-redis`,
Redis local isolé. Méthodologie identique au benchmark Sidekiq/SolidJobs (Ruby) : worker neuf par mesure, ordre des systèmes
alterné, **médiane de 6 répétitions de 1 000 jobs**, débit mesuré du premier au dernier job d'une file pré-remplie,
RSS/CPU de tout l'arbre de processus (sidecar Ruby inclus). Job CPU = boucle entière de 100 000 itérations, job IO = sleep 5 ms,
`mixed` = alternance des deux. Celery : pool `prefork`, `--prefetch-multiplier=1 -Ofair`, broker Redis, résultats ignorés.

| Workload | Conc. | System | Jobs/s | vs Celery | Queue p50 (ms) | Exec p50 (ms) | CPU-s/1,000 jobs | Peak RSS (MiB) | Marginal RSS/unit (MiB) | jobs/s/MiB |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cpu | 1 | celery | 134 | 1.00x | 4018 | 7.3 | 7.69 | 84 | - | 1.60 |
| cpu | 1 | solid-jobs-py | 134 | 1.00x | 4091 | 7.1 | 7.21 | 67 | - | 2.01 |
| cpu | 2 | celery | 261 | 1.00x | 2236 | 7.4 | 7.83 | 110 | 26.5 | 2.37 |
| cpu | 2 | solid-jobs-py | 263 | 1.01x | 2261 | 7.2 | 7.34 | 77 | 10.6 | 3.40 |
| cpu | 4 | celery | 520 | 1.00x | 1325 | 7.3 | 7.77 | 164 | 26.7 | 3.17 |
| cpu | 4 | solid-jobs-py | 501 | 0.96x | 1382 | 7.4 | 7.64 | 99 | 10.7 | 5.08 |
| cpu | 8 | celery | 957 | 1.00x | 917 | 7.5 | 8.46 | 270 | 26.4 | 3.55 |
| cpu | 8 | solid-jobs-py | 924 | 0.97x | 933 | 7.7 | 8.21 | 141 | 10.7 | 6.54 |
| io | 1 | celery | 166 | 1.00x | 3298 | 5.8 | 0.66 | 84 | - | 1.98 |
| io | 1 | solid-jobs-py | 147 | 0.88x | 3741 | 6.4 | 0.34 | 67 | - | 2.20 |
| io | 2 | celery | 330 | 1.00x | 1823 | 5.8 | 0.62 | 111 | 26.5 | 2.98 |
| io | 2 | solid-jobs-py | 295 | 0.89x | 2054 | 6.4 | 0.34 | 78 | 10.9 | 3.80 |
| io | 4 | celery | 654 | 1.00x | 1101 | 5.8 | 0.54 | 164 | 26.7 | 3.98 |
| io | 4 | solid-jobs-py | 583 | 0.89x | 1231 | 6.4 | 0.38 | 99 | 10.6 | 5.91 |
| io | 8 | celery | 1311 | 1.00x | 778 | 5.7 | 0.52 | 270 | 26.5 | 4.85 |
| io | 8 | solid-jobs-py | 1114 | 0.85x | 837 | 6.4 | 0.45 | 141 | 10.7 | 7.88 |
| mixed | 1 | celery | 149 | 1.00x | 3660 | 7.3 | 4.13 | 84 | - | 1.77 |
| mixed | 1 | solid-jobs-py | 138 | 0.93x | 3963 | 7.4 | 3.88 | 67 | - | 2.06 |
| mixed | 2 | celery | 294 | 1.00x | 2024 | 7.3 | 4.16 | 111 | 26.5 | 2.66 |
| mixed | 2 | solid-jobs-py | 280 | 0.95x | 2147 | 7.1 | 3.77 | 78 | 10.7 | 3.61 |
| mixed | 4 | celery | 582 | 1.00x | 1211 | 7.3 | 4.15 | 164 | 26.7 | 3.55 |
| mixed | 4 | solid-jobs-py | 553 | 0.95x | 1279 | 7.2 | 3.84 | 99 | 10.7 | 5.59 |
| mixed | 8 | celery | 1133 | 1.00x | 838 | 7.4 | 4.20 | 271 | 26.7 | 4.18 |
| mixed | 8 | solid-jobs-py | 1059 | 0.93x | 863 | 7.4 | 4.03 | 141 | 10.5 | 7.52 |

Rapport complet (enqueue, p95/p99, CPU %, efficacité de scaling, CSV) et code :
`../benchmark_sidekiq_solid-jobs/celery_vs_solid_jobs_py/` (`python bench.py`).

**Lecture des résultats (honnête) :**

- **Débit : parité en CPU, Celery devant de 5 à 15 % en IO/mixed, mais ce n'est pas un coût de solid-jobs-py.**
  Celery fork déjà ses workers, donc les sous-interpréteurs n'ajoutent pas de débit CPU. L'écart IO vient de `time.sleep(5 ms)`
  (la « charge IO » du benchmark) : sous macOS il dure ~5,6 ms dans un enfant forké (Celery prefork) contre ~6,2 ms dans le
  processus principal, un thread ou un sous-interpréteur (mesuré hors de tout framework). C'est l'écart de ~0,6 ms/job observé.
- **Surcoût du framework : plus faible que Celery.** Avec des jobs vides (`noop`, 5 000 jobs, médiane de 4 runs), après
  l'optimisation « ack + réservation en un aller-retour » (ci-dessous) : 1 worker 4 481 vs 2 309 jobs/s (1,94x),
  4 workers 7 640 vs 2 494 jobs/s (3,06x).
- **Optimisations testées** (avant → après, même machine, médianes) :
  - *Ack fusionné avec la réservation suivante* (implémenté) : l'ack part dans le même pipeline que la prochaine réservation,
    soit 1 aller-retour Redis par job au lieu de 2, avec le même fencing. `noop` : 3 697 → 4 481 jobs/s (+21 %) à c=1,
    5 963 → 7 640 jobs/s (+28 %) à c=4. En IO/mixed le gain (~50 µs sur ~6 ms) est sous le bruit de mesure :
    IO c=8 1 114 → 1 133, mixed c=8 1 059 → 1 095 jobs/s ; Celery reste devant en IO (0,86–0,91x).
  - *Script Lua unique* : déjà en place (réservation + jeton de fencing + claim en un seul script).
  - *MessagePack* : **rejeté**. Dans un sous-interpréteur, `msgpack` retombe sur son implémentation Python pure
    (extension C non utilisée) : ~26 µs par aller-retour contre ~6 µs pour le `json` C de la bibliothèque standard.
- **Mémoire : net avantage solid-jobs-py.** À concurrence 8 : ~141 MiB contre ~270 MiB (environ -48 %), soit ~10,7 MiB par
  worker supplémentaire contre ~26,5 MiB pour un process forké. Résultat : 1,1 à 1,8x plus de jobs/s par MiB.
  Cela confirme l'économie mémoire (~40 %) annoncée dans le RFC.
- **Fiabilité :** 144 mesures, toutes à 1 000/1 000 jobs exécutés : zéro erreur, zéro doublon. Ces garanties (réservation avec jetons
  de claim / fencing, récupération des nœuds morts) ne sont pas mesurées ici ; seul le débit, la latence et la mémoire le sont.
- Aucune latence d'exécution n'est dégradée : p50 d'exécution identique (~7 ms CPU), ~0,6 ms de plus en IO.
- Benchmark local synthétique, non une prédiction de capacité applicative. Celery tourne ici avec le start method `fork`
  forcé (macOS utilise `spawn` par défaut, non supporté par son pool prefork) et `OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES`.

Ce benchmark a aussi mis en évidence deux défauts corrigés dans solid-jobs-py : `interpreters.Queue.get(timeout=…)` fait de
l'attente active en Python 3.14 (remplacé par `get_nowait()` + sommeil) et une course au démarrage où la récupération pouvait remettre
en file les claims du nœud avant son premier heartbeat (désormais publié avant le démarrage des workers).

### Stress (concurrence 4 / 8 / 16)

5000 jobs, 3 répétitions, médianes (`results/stress-c4-8-16.md`). Débit en jobs/s, mémoire = pic RSS de l'arbre de processus.

| Charge | c | Celery | solid-jobs-py | Ratio | RSS Celery | RSS solid-jobs-py |
|---|---:|---:|---:|---:|---:|---:|
| CPU | 4 | 526 | 502 | 0,95x | 165 MiB | 99 MiB |
| CPU | 8 | 929 | 919 | 0,99x | 273 MiB | 142 MiB |
| CPU | 16 | 946 | 1023 | 1,08x | 467 MiB | 228 MiB |
| IO | 4 | 664 | 590 | 0,89x | 164 MiB | 99 MiB |
| IO | 8 | 1336 | 1154 | 0,86x | 272 MiB | 142 MiB |
| IO | 16 | 2170 | 2153 | 0,99x | 483 MiB | 226 MiB |
| Mixed | 4 | 589 | 560 | 0,95x | 165 MiB | 100 MiB |
| Mixed | 8 | 1163 | 1097 | 0,94x | 272 MiB | 143 MiB |
| Mixed | 16 | 1796 | 1877 | 1,04x | 487 MiB | 227 MiB |

Celery garde l'avantage en IO à faible concurrence (artefact du `sleep` en sous-interpréteur, voir plus haut) ; à c=16
solid-jobs-py rattrape ou dépasse Celery en CPU et en mixed, avec environ moitié moins de mémoire. Aucun job perdu.

### Stabilité (5 minutes par système)

4 workers, jobs CPU/IO mélangés, file maintenue à ~1000, un échantillon toutes les 10 s (`stability.py`, durée via
`BENCHMARK_STABILITY_DURATION`, 1800 s par défaut comme la version Ruby). Les résultats ci-dessous sont des runs courts
de 300 s, pas de 30 min.

| Système | Jobs/s médian | Jobs/s min | RSS début → fin | Pente RSS | Jobs terminés |
|---|---:|---:|---:|---:|---:|
| Celery | 590 | 569 | 165 → 165 MiB | +1,3 MiB/h | 176 734 |
| solid-jobs-py | 556 | 536 | 100 → 100 MiB | +3,5 MiB/h | 166 659 |

Débit et mémoire sont plats sur les deux systèmes : pas de fuite visible sur 5 min (une conclusion sur la durée
demande le run complet de 30 min). Débit mixed à c=4 : Celery ~6 % devant.

Commandes : `BENCHMARK_CONCURRENCY=4,8,16 BENCHMARK_REPETITIONS=3 BENCHMARK_JOBS=5000 BENCHMARK_NAME=stress-c4-8-16 .venv/bin/python bench.py`
puis `BENCHMARK_STABILITY_DURATION=300 .venv/bin/python stability.py`.

### Récapitulatif

| Axe | Résultat (solid-jobs-py vs Celery) |
|---|---|
| Débit CPU | Parité (0,95x à 1,08x selon la concurrence) |
| Débit mixed | 0,93–0,96x à c ≤ 8, 1,04x à c=16 |
| Débit IO | Celery devant de 5 à 14 % à c ≤ 8 (artefact du `sleep` en sous-interpréteur), parité à c=16 |
| Surcoût du framework (`noop`) | 1,94x (c=1) à 3,06x (c=4) plus rapide |
| Mémoire | environ −48 % (141 vs 270 MiB à c=8), 10,7 vs 26,5 MiB par worker |
| Stabilité (5 min) | Débit et RSS plats pour les deux, aucun job perdu ; run de 30 min non fait |
| Optimisations | Ack fusionné avec la réservation : fait (+21 à +28 % en `noop`). Lua unique : déjà en place. MessagePack : rejeté (plus lent en sous-interpréteur) |

En résumé : solid-jobs-py égale Celery en CPU et mixed, le dépasse nettement en surcoût et en mémoire, et reste derrière
de quelques pourcents en IO à faible concurrence.

### Benchmark du Warm IPC Pool

Mêmes charges que ci-dessus (2000 jobs, médianes de 3 répétitions, 1/2/4/8 workers, Python 3.14, 12 CPU, macOS). Dossier : `benchmark_celery-solid-jobs-py/` (`bench.py`, résultats complets dans `results/warm-ipc.md` et `.csv`). Pour les variantes warm, N = nombre de processus chauds (et de sous-interpréteurs engine qui gardent réservation et ACK). RSS = arbre de processus complet, sidecar Ruby inclus.

| Charge | N | Celery | native | warm (JSON) | warm (msgpack) |
|---|---:|---:|---:|---:|---:|
| noop (jobs/s) | 1 | 2162 | 4216 | 2858 | 2890 |
| noop | 4 | 2302 | 7077 | 5705 | 6128 |
| noop | 8 | 2142 | 6689 | 6056 | 5571 |
| cpu | 1 | 134 | 135 | 130 | 127 |
| cpu | 8 | 878 | 880 | 887 | 880 |
| io | 1 | 167 | 151 | 148 | 148 |
| io | 8 | 1337 | 1187 | 1164 | 1153 |
| RSS pic (MiB), N=8 | | 305 | 143 | 354 | 358 |

Lecture honnête :
- **Surcoût IPC** : sur des jobs vides, warm est ~30 % sous native (2858 contre 4216 jobs/s à N=1) mais reste 1,3x à 2,8x au-dessus de Celery. Chaque job ajoute un aller-retour Unix (engine → superviseur → worker).
- **CPU** : le parallélisme est identique (887 contre 880 jobs/s à N=8), le surcoût IPC est négligeable sur des jobs de ~7 ms.
- **I/O** : warm est ~12 % sous Celery (même écart que native, dû à la durée de `sleep`).
- **Mémoire** : warm consomme autant que Celery (~354 contre 305 MiB à N=8) et ~2,5x plus que native, car chaque worker est un vrai processus Python. Le gain mémoire des sous-interpréteurs est perdu : le warm pool se choisit pour la compatibilité, pas pour la performance.
- **MessagePack** : aucun gain mesurable (écarts dans le bruit, parfois plus lent). JSON reste le défaut.

#### Robustesse (script `benchmark_celery-solid-jobs-py/robustness.py`)

**Soak : 100 000 jobs vides, 4 workers chauds.** Aucune fuite observée : RSS de l'arbre (sidecar Ruby inclus), descripteurs de fichiers et threads sont constants du début à la fin.

| Configuration | Débit | RSS à 10 % → 100 % | FDs / threads | Processus workers utilisés |
|---|---:|---|---|---:|
| sans recyclage | 6148 jobs/s | 204,6 → 204,7 MiB | 27 / 16 (constants) | 4 |
| recyclage tous les 5000 jobs | 6157 jobs/s | 205,3 → 206,9 MiB | 27 / 16 (constants) | 24 |

Le recyclage ne coûte rien de mesurable en débit ici. Il n'était pas nécessaire pour ce job vide : le RSS plafonne sans lui (un job qui fuit réellement le justifierait).

**Chaos : 5000 jobs, 4 workers chauds, `job_timeout=2 s`.** Fautes injectées à la première tentative : 500 crashs avant l'effet, 500 crashs après l'effet, 100 jobs bloqués (timeout), plus 39 `SIGKILL` aléatoires sur les workers pendant l'exécution (1098 processus workers utilisés au total).

- **Aucun job perdu** : 5000/5000 ont produit leur effet ; rien ne reste dans les files, réservations ou retries (`IntegrityCheck`), aucune réservation invalide.
- **Doublons = at-least-once** : 500 effets dupliqués, exactement les 500 jobs crashés *après* leur effet. Aucun doublon dû aux `SIGKILL` externes (la fenêtre entre effet et ACK est étroite sur des jobs courts, ce n'est pas une garantie).
- Débit sous chaos : ~51 jobs/s (dominé par les timeouts de 2 s et le backoff de redémarrage).
- Limites : un seul scénario (graine fixe), pas de test « timeout pendant l'ACK », jobs courts uniquement.

## Développement

```sh
redis-server --port 6390 --save "" --appendonly no &
REDIS_URL=redis://127.0.0.1:6390/15 PYTHONPATH=src python3 -m unittest discover -s tests -t .
```

Les tests utilisent `FLUSHDB` sur la base indiquée : n'utilisez pas une base de production. Sans `SOLID_ENGINE_BIN` (le chemin de
`solid-engine-server`), les tests qui ont besoin d'un vrai serveur SolidEngine sont sautés.

GitHub lance toute la suite à chaque changement, sous Linux et macOS, avec Python 3.14 et 3.15, Ruby 3.2 à 4.0 et SolidEngine 1.3.0,
puis les tests SolidEngine avec sa version 1.2.1. Un test sauté y compte comme un échec, et une version n'est publiée que si tout est vert.

## Warm IPC Pool (modes d'exécution)

Pour les jobs qui utilisent des bibliothèques incompatibles avec les sous-interpréteurs, un pool de processus Python persistants (« chauds ») exécute les jobs. Les modules sont importés une seule fois par processus.

```python
class GenerateReport(Task, execution_mode="warm"):
    def execute_task(self, report_id): ...
```

```
solid-jobs --warm-workers 2 --warm-require legacy_reporting --warm-task myapp.jobs.GenerateReport ...
```

- Modes : `native` (sous-interpréteur, défaut), `warm`, `auto` (registre explicite `module.Class -> mode`, jamais d'inspection des arguments, aucun rejeu automatique sur l'autre moteur). Config : `Blueprint.configure_execution(default_mode, registry, warm_pool)`.
- Le pool ne fait qu'exécuter : réservation, jeton de fencing et ACK restent dans l'engine (sidecar Ruby). Un `ok` du worker n'est pas un ACK. Garantie **at-least-once**, jamais exactly-once : un job non idempotent peut être rejoué si un worker meurt après son effet.
- Transport : socket Unix 0600 dans un dossier 0700, trame 4 octets + JSON (MessagePack optionnel via `serializer="msgpack"`, plus lent dans les sous-interpréteurs, à mesurer), taille max 16 MiB, version et `request_id` vérifiés, pas de pickle, seules les sous-classes de `Task` autorisées sont chargées.
- Un job à la fois par processus. Timeout ou crash : le worker est tué et remplacé (backoff exponentiel), l'erreur retryable passe par la FailurePolicy. Recyclage via `max_jobs_per_worker` et `max_rss_mb`. Arrêt : drain puis kill.
- Options : `workers`, `startup_timeout`, `job_timeout`, `shutdown_timeout`, `max_jobs_per_worker`, `max_rss_mb`, `restart_backoff`, `serializer`, `max_message_bytes`, `allowed_modules`.
- Écarts avec la spec : `Task` (pas `Job`), pool de taille fixe (pas de `max_workers`/`idle_timeout`/scaling dynamique), les modules incompatibles se déclarent dans `warm_requires`. Benchmarks : voir ci-dessous.

## Licence

LGPL-3.0-or-later, comme [solid-jobs](https://github.com/nicolasva/solid-jobs). Voir [LICENSE.txt](LICENSE.txt).
