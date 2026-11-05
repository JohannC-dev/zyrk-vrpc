# Deux journées PumpAPI réellement importées

Les 48 archives des 2 et 3 novembre 2026 UTC ont été téléchargées et traitées
sur cette machine. Aucun VPS utilisé. L'import a terminé sans erreur en
2128,288 secondes, environ 35 min 28 s, vérification finale comprise.

Résultat local, en octets :

- Données binaires compressées : 5 181 042 849.
- Index SQLite horaires : 84 348 928.
- Données et index : 5 265 391 777, soit **5,27 Go décimaux**.
- Répertoire complet, métadonnées incluses, taille apparente : 5 265 537 638.
- Espace alloué mesuré par `du -s -B1` : 5 265 903 616.
- Archives temporaires restantes dans cet import : zéro.

Le jeu conserve 39 715 953 événements portant les tags `pump` ou `pump-amm`,
avec 129 643 mints distincts indexés. Ce sont des événements fournisseur, pas
un compte certifié de trades individuels : certaines lignes regroupent plusieurs
opérations. Toutes les actions des deux protocoles sont retenues sous la projection
`pumpapi-economic-v1`, dont le détail et les omissions figurent dans chaque rapport.

Les deux manifestes totalisent 29 263 811 750 octets d'archives source. Les archives
brutes ont été supprimées après publication et vérification de chaque heure.
Les signatures, quantités, réserves, frais et breakdown présents dans la projection
restent conservés. L'import ne certifie pas l'ordre des transactions ni l'exhaustivité
sur la chaîne et n'implémente pas de simulation.

Les contrôles portent sur les 48 tailles téléchargées, la lecture zstd/JSON jusqu'à
la fin, la restitution exacte de chaque bloc binaire, les empreintes SHA-256 de
chaque fichier enregistré, les comptes de lignes/blocs et `PRAGMA quick_check` de
chaque index. Une seconde vérification de toutes les empreintes a été effectuée
en fin d'import. Quatre requêtes par token, réparties sur les débuts/fins des deux
journées, ont également retourné des événements du mint attendu.

Rapports reproductibles : `2026-11-02_03.json` et `read-check.json` dans ce dossier.
Les données sont dans `token-history/data/pumpapi-2026-11-02_03/`, exclues de Git.
La commande de reprise et de consultation du statut est décrite dans le README
principal de `token-history`. Aucun service périodique n'a été installé.

Cette mesure porte réellement sur deux jours. Elle ne démontre pas encore que
plusieurs semaines tiendront dans 30 Go avec le format actuel.
