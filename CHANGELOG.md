# Changelog

## 0.5.0

Avant la mise à jour, si l'utilisateur Redis de vos serveurs est limité (ACL) : permettez-lui les nouvelles clés `solid_jobs:crashes:*`. Si ses
commandes sont permises une à une, il lui faut aussi `HGETALL`, `HLEN`, `HVALS`, `HEXISTS` et `PEXPIRE` : sans elles, les jobs d'un serveur qui
a planté ne reviennent pas.

### Ajouté

- **Un job qui arrête son serveur à chaque fois ne revient plus sans fin.** Dans Redis, il revient `max_crashes` fois, 3 par défaut, puis
  part dans les jobs abandonnés, avec la raison et le nombre de ses crashs. `max_crashes = None` garde l'ancien comportement.
  - Les crashs sont comptés dans Redis, une fois chacun, dans le script qui rend le job. Redémarrer tous les serveurs ne les efface pas.
  - Les autres jobs ne paient pas pour lui. Un job n'est abandonné que s'il tournait seul à son dernier crash : dès le troisième, s'il avait
    des voisins, le serveur l'exécute seul.
  - Un arrêt n'est pas un crash, même si le processus est tué avant la fin de ses jobs. Un serveur qui était seulement coupé de Redis
    retire le crash.
  - Voir « Quand un job arrête son serveur à chaque fois » dans le README, aussi pour ce qu'on ne peut pas distinguer d'un crash, et pour
    SolidEngine, qui compte lui-même.
- L'événement `job.crashed`, à chaque crash d'un job dans Redis. `job.dead` arrive aussi pour un job abandonné de cette façon.
  `after_final_failure` n'est pas appelé dans ce cas.

### Changé

- Le prochain job d'un serveur peut attendre : quand un job qui a peut-être arrêté plusieurs serveurs doit tourner seul, pendant 60 secondes,
  ou plus après d'autres crashs. Un avertissement dans les logs donne son identifiant.

## 0.4.0

Avant la mise à jour, vérifiez que la commande `solid-jobs` est relancée quand elle se termine avec le statut 1, par exemple par systemd avec
`Restart=on-failure` et `RestartSec=5`.

### Changé

- **Un serveur ne continue plus sans une partie qui s'est arrêtée seule.** Quand un worker, le scheduler, le heartbeat ou un autre de ses
  threads s'arrêtait à cause d'un défaut, le serveur continuait et se disait toujours en marche. Sans worker, il n'exécutait plus rien.
  Maintenant, les logs donnent le nom de cette partie, la raison et le job en cours. La commande laisse finir les autres jobs, puis se termine
  avec le statut 1. Voir « Quand une partie du serveur s'arrête seule » dans le README.
- **Pour un programme qui lance lui-même un `Conductor`**, `running()` devient faux dès qu'une partie s'est arrêtée seule. Les autres
  travaillent encore jusqu'à l'appel de `stop()` : `if server.running(): server.stop()` n'arrête donc rien dans ce cas, appelez `stop()` sans
  condition.

### Ajouté

- `server.degraded` : les noms des parties qui se sont arrêtées seules. L'événement `worker.degraded`, émis à ce moment.

### Corrigé

Un worker s'arrêtait pour de bon dans ces cas, et continue maintenant :

- **Un job dont les options de reprise sont illisibles**, parce qu'un autre programme les a écrites. Quand il échoue, il part dans les échecs,
  avec un avertissement. Un `failure_count` illisible compte pour zéro.
- Un job qui échoue après avoir imbriqué ses arguments trop profondément pour JSON, ou dont `retry_delay` ajoute au job ce que JSON refuse.
  Il est rangé tel qu'il a été publié.

Et aussi :

- **Le pool de processus chauds survit à un manque passager de fichiers ouverts.** Il n'écoutait plus, et chaque job chaud attendait jusqu'à
  `job_timeout` avant d'échouer ; ou il perdait un processus pour de bon.
- **Un job planifié imbriqué sur presque 1 000 niveaux ne bloque plus les suivants.** Le scheduler échouait sur lui à chaque passage, et plus
  aucun job planifié ni aucune reprise ne partait. Ce job va maintenant en quarantaine.
- Le bail d'un job SolidEngine est encore prolongé après une réponse incompréhensible du serveur SolidEngine.
- Quand l'application arrête elle-même le serveur que reçoit son hook `startup`, la commande se termine. Elle restait, sans serveur.

### Limite connue

- Un job qui arrête son serveur à chaque fois, par exemple avec `os._exit()` ou en prenant toute la mémoire, revient à chaque démarrage.

## 0.3.2

Le code est celui de la 0.3.1. Vérifiée avec Python 3.14 et 3.15, Ruby 3.2 à 4.0, et SolidEngine 1.2.1 et 1.3.0.

## 0.3.1

### Changé

- Un second Ctrl-C ne quitte plus aussitôt : la commande attend la fin des jobs, au plus `--timeout` et 5 secondes. Pour attendre moins
  longtemps, réduisez `--timeout`.

### Corrigé

- **Un second signal pendant l'arrêt ne coupe plus les jobs en cours.** `foreman`, par exemple, en envoie deux pour un seul Ctrl-C : le serveur
  mourait aussitôt, et ses jobs attendaient d'être repris par un autre.

## 0.3.0

Mettez à jour la gemme en même temps : `gem install solid-redis` (2.0 ou plus). Lisez aussi les trois premiers points de « Changé ».

### Sécurité

- Corrige un défaut de sécurité dans la connexion au sidecar, présent dans les versions précédentes. Mettez à jour sans attendre.

### Ajouté

- **Choix entre Redis et SolidEngine**, pour tout ou file par file : `config.backend`, `config.url`, `config.backends`,
  `config.channel_backends`, les mêmes clés dans le fichier de configuration, et les options `--backend` et `--engine-url`. Avec
  SolidEngine seul, ni Redis ni Ruby ne sont nécessaires. Voir « Redis ou SolidEngine » dans le README. Client SolidEngine natif
  (`backends.SolidEngine`).
- Un backend Redis peut avoir sa propre `url`, pour publier vers un autre Redis. Un serveur dont l'un des channels est dans un autre
  Redis que le sien ne démarre pas et dit pourquoi : il ne lirait jamais ces jobs.
- `HeldTasks` : les jobs arrivés à échéance dont la file est partie vers un autre backend.
- `QuarantinedTasks` : ce qui n'est pas un job, mis de côté octet pour octet, qu'il vienne des jobs planifiés, d'une file ou d'un serveur
  qui a planté.
- `Counters.held()` et `quarantined()`, `report.quarantined` dans `IntegrityCheck`, événements
  `job.promotion_blocked` et `job.quarantined`.
- `redis_pool.idempotent_call` : une écriture qui peut tourner deux fois, et qui est donc renvoyée si sa réponse se perd.
- Un sidecar mort est relancé, sur la même socket, dans un serveur comme dans un programme qui ne fait que publier.
- `server.abandoned` : ce que `stop()` n'a pas pu arrêter. `stop()` renvoie l'état et les compteurs de chaque worker.

### Changé

- **`solid-redis` 2.0 est nécessaire** (`gem "solid-redis", "~> 2.0"`). Les scripts Lua sont ceux de SolidJobs 0.9.0 pour Ruby.
- **Quand la réponse de Redis se perd, `enqueue` lève une erreur** (`RedisConnectionError`, `outcome_unknown` vaut `True`) alors que le job est
  peut-être enregistré. Avant, l'écriture était renvoyée en cachette et le job pouvait être rangé deux fois. Voir « Quand la réponse de
  Redis se perd » dans le README.
- **Les jobs d'un serveur qui a planté reviennent après 10 à 25 secondes sur le même hôte, et non plus tout de suite.** Il faut trois signes
  de vie manqués, et plus seulement un processus disparu : un serveur dans un autre conteneur du même nom d'hôte pouvait perdre des jobs
  qu'il exécutait encore. Pour les autres hôtes, c'est toujours une minute environ. Voir « Quand un serveur disparaît » dans le README.
- Un serveur qui démarre ne reprend que les jobs des serveurs plantés de son propre hôte. Son scheduler s'occupe des autres hôtes, 30 à 45
  secondes après le démarrage : il vérifie d'abord que ses propres signes de vie atteignent Redis.
- `backends.Redis.claim()` renvoie `None` tant que le job précédent qu'il a donné pour cette file n'est pas réglé. Il en donnait un second, et le
  premier ne pouvait plus être confirmé.
- Un utilisateur Redis dont les commandes sont autorisées une par une a aussi besoin de `HEXISTS`, `PTTL`, `TYPE` et `ZSCORE`, et de `HKEYS`,
  `HMGET` et `HSCAN` pour lire la quarantaine. Sans `PTTL`, les jobs d'un serveur planté ne reviennent pas ; les logs le disent.
- Les intercepteurs de publication ne s'exécutent plus une seconde fois quand un job planifié arrive à échéance.
- Un texte coupé au milieu d'un emoji est refusé à la publication : le job était accepté, puis perdu quand un worker le prenait.
- À la fin du délai d'arrêt, un job encore en cours est interrompu par `ExecutionHalt` et rendu à sa file. Si un worker ne se termine pas
  malgré cela, la commande le signale et quitte avec le statut 1 au lieu d'attendre.
- `sys.exit()` dans un job est un échec de ce job, qui suit les règles de nouvelle tentative.

### Corrigé

- **Une panne de Redis de plus d'une minute ne fait plus tourner deux fois les jobs en cours.** Il ne restait aucun signe de vie : chaque
  serveur croyait tous les autres morts et rendait leurs jobs à leurs files. Un redémarrage de Redis sur une sauvegarde de plus d'une minute
  avait le même effet. Un serveur plus ancien le fait encore : tous ceux de ce Redis doivent être à jour, ceux de Ruby compris.
- Un serveur dont l'horloge retarde de plus d'une minute ne se fait plus prendre ses jobs en cours : seul Redis mesure son silence.
- **Un job sans `id`, ou que Python ne sait pas lire, n'arrête plus le worker qui le prend.** Deux suffisaient à arrêter pour de bon les deux
  workers d'un serveur. Ce job part maintenant en quarantaine.
- Une entrée qui n'est pas du JSON n'est plus supprimée : elle part en quarantaine. Si Redis le refuse, par exemple à un utilisateur sans droit
  sur `solid_jobs:quarantine:*`, elle reste dans sa file, derrière les jobs.
- Un job dont Redis ne peut pas enregistrer la réservation, ou qu'il refuse de rendre à sa file après un crash, n'est plus supprimé. Il
  n'empêche plus les autres de revenir, ni un serveur de démarrer.
- Un job ne reste plus en plan quand Redis exécute une réservation après que le worker a cessé de l'attendre. Il ne tournait qu'une fois le
  serveur arrêté.
- Un job d'un serveur planté n'attend plus 30 secondes de plus quand la réponse de Redis se perd.
- Un processus créé par `fork` (gunicorn avec `--preload`, `multiprocessing`) ouvre ses propres connexions et ne reste plus bloqué.
- **Un worker ne s'arrête plus en silence.** Une erreur de Redis (`LOADING` après un redémarrage, `READONLY`, `OOM`, droit ACL manquant), une
  réponse perdue, `sys.exit()` ou un argument modifié par le job le terminaient pour de bon, alors que le serveur paraissait en bonne santé.
- Un job planifié n'est plus perdu si la connexion à Redis se coupe pendant que le scheduler le déplace. Avant, il était retiré, puis republié.
- Un job n'est plus relancé parce que Redis était absent au moment de le confirmer : le worker répète la confirmation.
- `systemctl stop`, Heroku et Ctrl-C envoient le signal d'arrêt à tous les processus à la fois : le sidecar et les processus chauds
  s'arrêtaient avant le serveur. Les jobs qui se terminaient ne pouvaient plus être confirmés, et un job chaud était coupé.
- Un membre planifié illisible, une file cassée ou une erreur de récupération n'arrêtent plus le scheduler.
- Un job dont le programme de publication a disparu en cours de route ne bloque plus sa file pendant 30 secondes.
- La récupération et la promotion rendent le job tel qu'il a été écrit : les grands entiers et les listes vides ne changent plus.
- `requeue` publie le job avant de le retirer : une coupure entre les deux n'en perd plus.
- `retry_delay` qui renvoie `nan` ou l'infini, ou une erreur dont le message est illisible, ne cassent plus le traitement de l'échec.
- Les connexions des threads terminés sont fermées.
- Sous Linux, l'arrêt d'un serveur qui a des processus chauds laissait un thread bloqué. Il pouvait prendre la première connexion du
  serveur suivant, démarré dans le même programme.
- Arrêt : tous les workers partagent un seul délai, le heartbeat s'arrête en dernier, et aucun job n'est rendu à sa file tant qu'un worker peut
  encore l'exécuter.

## 0.2.0

- Warm IPC Pool : modes `native`/`warm`/`auto`, processus persistants supervisés, options CLI `--warm-*`.
- Licence LGPL-3.0-or-later.
- Performance : l'ack d'un job est envoyé dans le même pipeline Redis que la réservation suivante (1 aller-retour par job au lieu de 2, fencing inchangé).

## 0.1.0

- Port Python de solid-jobs : workers en sous-interpréteurs (PEP 734), Redis via un sidecar Ruby embarquant `solid-redis`.
- Reserve/ack/requeue fiables avec fencing, recovery, retries, planification, `IntegrityCheck`, CLI `solid-jobs`.
