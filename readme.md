# AMQ Protocol Examples

Petits scripts d'exemple utilisant RabbitMQ (pika). Le dépôt inclut des exemples de publication/consommation point-à-point avec gestion de retry/DLQ et un exemple d'échange de type topic.

## Structure
- [producer.py](producer.py) — produit des messages vers la file `tasks`.
- [worker.py](worker.py) — consommateur de `tasks` avec retry TTL et DLQ (voir la fonction [`worker.main`](worker.py)).
- [topic_pub.py](topic_pub.py) — publie des événements sur l'échange topic `logs`.
- [topic_sub.py](topic_sub.py) — souscripteur topic (voir la fonction [`topic_sub.main`](topic_sub.py)).
- [docker-compose.yml](docker-compose.yml) — démarre RabbitMQ (UI sur 15672).

## Pré-requis
- Python 3.8+
- pip package `pika`
- Docker & Docker Compose (optionnel si vous avez un RabbitMQ accessible)

Installer pika :
```sh
pip install pika
```

## Démarrage rapide (Docker)
Démarrer RabbitMQ :
```sh
docker-compose up -d
```
Accéder à l'UI : http://localhost:15672 (utilisateur / mot de passe : `dev` / `dev`).

## Utilisation des scripts
1. Lancer le worker (consommateur durable avec retry/DLQ) :
```sh
python worker.py
```

2. Produire des tâches (enverra 50 messages vers `tasks`) :
```sh
python producer.py
```
Le producteur crée les queues/exchanges nécessaires si elles n'existent pas.

3. Exemple topic — publier :
```sh
python topic_pub.py
```

4. Exemple topic — souscrire (pattern par défaut `app.*`) :
```sh
python topic_sub.py "app.*"
```

## Comportement important
- Le worker utilise une file de retry `tasks.retry` avec TTL de 5s. Les messages retry sont renvoyés vers `tasks` via les headers `x-retries` jusqu'à `MAX_RETRIES` (3). Après épuisement, le message est envoyé en DLQ (`dead`) via l'exchange `dlx`.
- Les échanges/queues sont déclarés idempotemment par les scripts pour faciliter l'exécution dans n'importe quel ordre.

## Fichiers et symboles
- [producer.py](producer.py)
- [worker.py](worker.py) (fonction principale : [`worker.main`](worker.py))
- [topic_pub.py](topic_pub.py)
- [topic_sub.py](topic_sub.py) (fonction principale : [`topic_sub.main`](topic_sub.py))
- [docker-compose.yml](docker-compose.yml)

## Remarques
- Les noms et identifiants RabbitMQ par défaut sont définis dans [docker-compose.yml](docker-compose.yml) (utilisateur `dev` / `dev`).
- Ajuster les paramètres (TTL, nombre de retries, préfetch) directement dans [worker.py](worker.py) et [producer.py](producer.py) selon vos besoins.