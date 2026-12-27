# Changelog

## 0.3.0

Mettez à jour la gemme en même temps : `gem install solid-redis` (2.0 ou plus). Lisez aussi le deuxième point de « Changé ».

### Sécurité

- Corrige un défaut de sécurité dans la connexion au sidecar, présent dans les versions précédentes. Mettez à jour sans attendre.

### Ajouté

- **Choix entre Redis et SolidEngine**, pour tout ou file par file : `config.backend`, `config.url`, `config.backends`,
  `config.channel_backends`, les mêmes clés dans le fichier de configuration, et les options `--backend` et `--engine-url`. Avec
  SolidEngine seul, ni Redis ni Ruby ne sont nécessaires. Voir « Redis ou SolidEngine » dans le README. Client SolidEngine natif
  (`backends.SolidEngine`).
- Un backend Redis peut avoir sa propre `url`, pour publier vers un autre Redis. Un serveur dont l'un des channels est dans un autre
  Redis que le sien ne démarre pas et dit pourquoi : il ne lirait jamais ces jobs.
- `HeldTasks` : les jobs arrivés à échéance dont la file est partie vers un autre backend. `QuarantinedTasks` : les membres illisibles
  mis de côté par le scheduler. `Counters.held()` et `quarantined()`, `report.quarantined` dans `IntegrityCheck`, événements
  `job.promotion_blocked` et `job.quarantined`.
- `redis_pool.idempotent_call` : une écriture qui peut tourner deux fois, et qui est donc renvoyée si sa réponse se perd.
- Un sidecar mort est relancé, sur la même socket, dans un serveur comme dans un programme qui ne fait que publier.
- `server.abandoned` : ce que `stop()` n'a pas pu arrêter. `stop()` renvoie l'état et les compteurs de chaque worker.

### Changé

- **`solid-redis` 2.0 est nécessaire** (`gem "solid-redis", "~> 2.0"`). Les scripts Lua sont ceux de SolidJobs 0.7.0 pour Ruby.
- **Quand la réponse de Redis se perd, `enqueue` lève une erreur** (`RedisConnectionError`, `outcome_unknown` vaut `True`) alors que le job est
  peut-être enregistré. Avant, l'écriture était renvoyée en cachette et le job pouvait être rangé deux fois. Voir « Quand la réponse de
  Redis se perd » dans le README.
- Les intercepteurs de publication ne s'exécutent plus une seconde fois quand un job planifié arrive à échéance.
- Un texte coupé au milieu d'un emoji est refusé à la publication : le job était accepté, puis perdu quand un worker le prenait.
- À la fin du délai d'arrêt, un job encore en cours est interrompu par `ExecutionHalt` et rendu à sa file. Si un worker ne se termine pas
  malgré cela, la commande le signale et quitte avec le statut 1 au lieu d'attendre.
- `sys.exit()` dans un job est un échec de ce job, qui suit les règles de nouvelle tentative.

### Corrigé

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
