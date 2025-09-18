# Rare Sats Indexer / Indexeur de Satoshis Rares

A Python script to index and categorize rare Bitcoin satoshis in a PostgreSQL database.

Un script Python pour indexer et catégoriser les satoshis rares Bitcoin dans une base de données PostgreSQL.

## Description

This script analyzes the Bitcoin blockchain to identify and catalog different types of rare satoshis according to various categories:

Ce script analyse la blockchain Bitcoin pour identifier et cataloguer différents types de satoshis rares selon diverses catégories :

- **Uncommon** / **Non communs** : First satoshi of each block / Premier satoshi de chaque bloc
- **Black Uncommon** / **Non communs noirs** : Last satoshi of each block / Dernier satoshi de chaque bloc
- **Alpha** : Multiples of 100 million satoshis / Multiples de 100 millions de satoshis
- **Omega** : Satoshis ending with 99,999,999 / Satoshis se terminant par 99,999,999
- **Palindromes** : Palindromic satoshi numbers / Numéros de satoshis palindromiques
- **Epic** / **Épiques** : First satoshi after each halving / Premier satoshi après chaque halving
- **Rare** / **Rares** : First satoshi after each difficulty adjustment / Premier satoshi après chaque ajustement de difficulté
- And many other specialized categories... / Et beaucoup d'autres catégories spécialisées...

## Prerequisites / Prérequis

- Python 3.7+
- PostgreSQL
- Bitcoin Core node with RPC enabled / Nœud Bitcoin Core avec RPC activé
- Python dependencies / Dépendances Python : `psycopg2`, `python-bitcoinrpc`, `tqdm`

## Installation

1. Clone this repository / Clonez ce repository
2. Install dependencies / Installez les dépendances :
```bash
pip install psycopg2-binary python-bitcoinrpc tqdm
```

## Configuration

Modify the configuration variables in the script:

Modifiez les variables de configuration dans le script :

```python
DB_CONFIG = {
    "dbname": "your_db",
    "user": "your_user",
    "password": "your_password",
    "host": "localhost",
    "port": "5432"
}

RPC_CONFIG = {
    "rpc_user": "your_rpc_user",
    "rpc_password": "your_rpc_password",
    "rpc_host": "127.0.0.1",
    "rpc_port": 8332
}
```

## Usage / Utilisation

```bash
# Full indexing / Indexation complète
python rare_sats_indexer.py

# Limit number of blocks / Limiter le nombre de blocs
python rare_sats_indexer.py --max-blocks 1000

# Reset table / Réinitialiser la table
python rare_sats_indexer.py --reset
```

## Features / Fonctionnalités

- Parallel processing for better performance / Traitement parallélisé pour de meilleures performances
- Automatic resume from last processed block / Reprise automatique depuis le dernier bloc traité
- Optimized index generation for queries / Génération d'index optimisés pour les requêtes
- Support for past, present and future blocks (estimation) / Support des blocs passés, présents et futurs (estimation)
- Detailed logging and progress bar / Logging détaillé et barre de progression

## Database Structure / Structure de la base de données

The script creates a `rare_sats_master` table with all categorization flags and associated metadata.

Le script crée une table `rare_sats_master` avec tous les flags de catégorisation et métadonnées associées.

## License / Licence

MIT License - see LICENSE file for details / voir le fichier LICENSE pour plus de détails.

## Author / Auteur

Inatendu29