# Index temporel des mouvements : essai local

L'index compressé permet une recherche interactive sur les deux journées testées.
La requête de référence passe de **40,743 s à 30,23 ms** en médiane, avec les
mêmes **150 séries** sur chaque passage. L'index occupe **82,3 Mo sur disque**.
Ce résultat valide le prototype local. L'intégration produit et le traitement
des trois mois ne sont pas réalisés.

Tous les calculs ont eu lieu sur la machine locale. Le VPS a seulement fourni,
en lecture seule, un fichier horaire supplémentaire pour vérifier la frontière
de fin. Aucun calcul de signaux ni déploiement sur le VPS.

## Mesures comparables

Requête : hausse ×11 et chute ÷11 dans une même fenêtre de 15 s, entre le
1er novembre 2026 à 00 h UTC inclus et le 3 novembre à 00 h exclu.
×11 signifie +1000 % ; ÷11 signifie environ −90,91 %.
Le minimum par opération est 0,001 SOL. Les jambes peuvent partager un point,
et leur ordre est libre.

| Version | Médiane de recherche | Minimum à maximum | Pic RSS de recherche | Index sur disque |
| --- | ---: | ---: | ---: | ---: |
| Minima journaliers et relecture des trades | 40,743 s | 39,496 à 41,327 s | 168,2 Mo | 45,1 Mo |
| Intervalles en lignes SQLite | 57,64 ms | 55,17 à 61,19 ms | 22,6 Mo | 298,3 Mo |
| Mêmes intervalles compressés | 30,23 ms | 29,07 à 35,26 ms | 10,6 Mo | 82,3 Mo |

Cinq passages par version, dans l'ordre A/B/C répété cinq fois. Chaque passage
compare la liste exacte des séries avec celle validée indépendamment par Opus.
Aucune erreur et aucune différence. Le temps externe inclut le lancement du
programme, les contrôles de révision des sources, la recherche et l'écriture JSON.
Il exclut le démarrage du wrapper Python, ainsi que l'API et l'interface qui
n'existent pas encore pour ce moteur.

Compilation Rust release, machine locale Ryzen 5 3600, 12 threads logiques,
stockage NVMe, priorité réduite. Charge moyenne avant les passages entre
0,36 et 1,43 sur 12 threads. Cache système non purgé ; certaines premières
exécutions lisent physiquement le disque, les dernières utilisent le cache.
Ce n'est pas une mesure garantie à cache froid ni sous concurrence.
Le plafond de 768 Mio concerne l'espace d'adressage du processus ; le RSS
mesuré ne comprend pas le cache fichiers du système.

### Pourquoi le temps baisse

La référence relit 2 715 blocs THP2, soit 119,8 Mo compressés et 2 525 564 lignes.
La préparation des opérations prend 40,584 s en médiane ; le calcul des mouvements
prend 62,7 ms. Le CPU médian est de 40,576 s pour 40,743 s de temps total.
Ces compteurs et chronométrages localisent le coût dans le décodage, la
normalisation et le tri des opérations.

La version compressée lit 8 533 fragments contenant 1 711 898 octets compressés,
décode 147 841 intervalles et en soumet 61 351 au calcul. Elle ne décode aucun
bloc de trades. Son CPU médian est de 29,59 ms pour 30,23 ms de temps total.
Elle lit toujours des métadonnées sources et la base SQLite. Le gain vient
du travail préparé lors de la construction, sans cache de réponses de requêtes.
Les premières requêtes diagnostiques sont séparées des cinq passages retenus.

Le coût de stockage augmente de 37,2 Mo par rapport aux minima journaliers.
Le format compressé conserve exactement les mêmes preuves que les lignes
SQLite, en réduisant leur index de 298,3 Mo à 82,3 Mo.

## Construction et mémoire

| Étape | Temps externe | Pic RSS |
| --- | ---: | ---: |
| Lecture et normalisation locales, 50 fichiers horaires | 807,90 s | 252,1 Mo |
| Construction des intervalles | 42,28 s | 97,4 Mo |
| Compression de l'index | 6,67 s | 42,4 Mo |

Chaque étape de construction n'a été mesurée qu'une fois. Il faut environ
14 min 17 s pour préparer l'index compressé depuis la source locale.
La construction journalière de référence, mesurée séparément sur la même
extraction, prend 30,38 s.

Les 25 998 188 opérations admises des deux journées produisent 3 688 307
intervalles conservés pour les facteurs 2 à 11. Le compacteur écarte
56 412 062 intervalles redondants et remplace 156 807 preuves de même fin.
Les 194 905 fragments compressés ont une limite de 8 192 intervalles chacun.
Chaque fragment a été décompressé et comparé octet par octet à sa source lors
de la construction. Les deux bases passent `PRAGMA integrity_check`.

L'extraction utilise 1 915 954 880 octets temporaires sur disque. Ces partitions
ont été supprimées après validation ; les sources locales et les trois index
sont conservés. La version actuelle construit d'abord l'index relationnel :
il faut aussi prévoir ses 298,3 Mo de disque transitoire et les journaux SQLite.

**La RAM de recherche dépend aussi du nombre de résultats.** Sur 45 cas de
contrôle, la version compressée monte à 203,1 Mo pour 22 593 séries en mode
« les deux », facteur 2, fenêtre d'une heure. Le prototype accumule les preuves
et construit leur JSON complet. Une réponse paginée ou diffusée progressivement
reste à faire. Les temps de ces contrôles vont de 7,9 à 476,1 ms, mais chaque
cas n'a qu'un passage et une partie a partagé la machine avec une compilation.
Ils ne remplacent pas le benchmark alterné de la requête de référence.

## Ce que conserve l'index

Pour chaque série, époque temporelle, direction et facteur entier 2 à 11,
l'index conserve les intervalles de mouvements utiles et leurs références sources.
Un intervalle contenant une autre preuve du même seuil est redondant pour les
contraintes de dates, de durée et de fenêtre commune avec l'autre mouvement.
Cette propriété suppose un ordre libre et autorise les points partagés.

Les files monotones trouvent le départ admissible le plus récent pour chaque
fin. Un nouveau départ qui n'avance pas rend le nouvel intervalle redondant.
À fin égale, le départ le plus récent remplace l'ancien. Un recul de timestamp
sépare les époques, qui ne sont jamais combinées. Les durées maximales acceptées
vont de 15 s à 1 h ; aucune grille de durées n'est précalculée.

Les fragments sont groupés par facteur, série et époque. Leurs bornes écartent
uniquement des fragments impossibles ; chaque intervalle lu subit ensuite les
filtres exacts. La requête conserve le meilleur départ par direction.
L'index dépend du minimum de montant choisi à la construction. Changer ce
minimum exige de reconstruire les preuves. Les seuils rationnels hors grille
et des facteurs distincts pour chaque jambe ne sont pas exposés par ce prototype.

## Exactitude et frontières

- Six tests Rust release passent. L'oracle synthétique utilise toutes les paires
  et des produits entiers indépendants, avec dates partielles, mêmes timestamps,
  ruptures d'ordre, seuils, poussière et grandes quantités.
- La fixture THP2 vérifie des opérations rangées avant ou après leur vraie heure,
  l'exclusion exacte de la borne de fin et l'erreur sur une garde manquante.
- Les 45 cas réels comparent les listes de séries, toutes les preuves et le nombre
  d'intervalles admissibles entre les deux formats. Facteurs 2, 4 et 11 ; modes
  hausse, chute et les deux ; durées 15 s, 60 s et 1 h ; dates complètes ou partielles.
  Le moteur de combinaison est partagé : ce n'est pas un recalcul indépendant
  exhaustif de chaque paramètre.
- La relecture des opérations sources vérifie les 300 jambes des 150 séries de
  référence, avec produits croisés, montants, identité de série, dates et durées.
- Trois contrôles négatifs rejettent un index incomplet, une révision source
  modifiée et une recherche dépassant la couverture.

Les 50 fichiers couvrent le 31 octobre 23 h au 3 novembre 00 h inclus.
L'heure ajoutée après la fenêtre contient **zéro opération admissible située
dans les deux journées** ; l'heure précédente également. Les 34 213 480
opérations normalisées mises en partitions, les identités de séries et les
révisions des 49 fichiers originaux restent identiques au premier essai.
Les 38 décalages entre heure de rangement et timestamp comptés ici incluent
les petites opérations, contrairement aux 32 mentionnés par Opus après minimum.

Une heure de garde ne prouve pas l'absence de retards plus longs. Les données
non normalisées et non admissibles restent exclues. La couverture de la chaîne
n'est donc pas certifiée.

Opus a confirmé indépendamment l'ensemble de 150 séries du premier calcul.
Le nouvel index retrouve cet ensemble. **Opus n'a pas revu ce compacteur ni
validé les mesures de performance.** Sa revue reste dans
[le rapport précédent](../price-signals/opus-review.md).

## Ce qui reste avant intégration

1. Construire et interroger les trois mois par lots, en conservant les mouvements
   qui traversent les frontières des lots et les combinaisons entre lots.
   Le prototype charge une des 256 partitions de l'extraction à la fois ; ces
   partitions grossiraient avec l'historique. Ce n'est pas encore un constructeur
   à mémoire constante pour une durée quelconque. Aucune extrapolation de RAM,
   de temps ou de disque sur trois mois n'est présentée comme une mesure.
2. Paginer les résultats et leurs preuves. La recherche actuelle peut renvoyer
   des dizaines de milliers de séries ; le plafond du processus arrête un
   dépassement, il ne remplace pas une gestion des résultats bornée en mémoire.
3. Gérer les ajouts et corrections de données selon leur timestamp réel, avec
   reprise et politique de finalisation. L'index actuel rejette une révision
   modifiée et demande une reconstruction.
4. Définir la qualité des signaux avant de les exposer : le prix est un prix
   moyen d'exécution. Le minimum de 0,001 SOL ne suffit pas à exclure tous les
   prix aberrants. Une pointe admissible suivie d'un retour peut encore satisfaire
   « les deux » avec un point partagé. Ce résultat mathématique ne garantit pas
   un mouvement exploitable ; changer cette règle impose de revoir la réduction.
5. Brancher l'API et les filtres de l'interface après ces adaptations. Aucun
   service, signal temps réel ou écran produit n'a été activé dans cet essai.

## Reproduction et preuves

Mesures exactes : [summary.json](summary.json). Contrôles des paramètres :
[parameter-checks.json](parameter-checks.json). Réponse et preuves :
[query.json](query.json), [proof-verification.json](proof-verification.json).
Les `resources-query-*.json` contiennent les compteurs système et les
`query-*.json` les compteurs applicatifs des cinq passages.

```sh
cargo test --release --locked --offline --example price_signal_audit
cargo build --release --locked --offline --example price_signal_audit
python3 scripts/bench-price-signal-temporal.py data/price-signals-temporal/work /tmp/price-bench-new audits/price-signals/query-1.json
python3 scripts/verify-price-signal-temporal.py data/price-signals-temporal/work /tmp/price-checks-new.json
```

Les chemins de sortie doivent être nouveaux. Pour reconstruire un index,
relancer l'extraction locale, puis `temporal-index` et `temporal-pack` ;
la CLI affiche les arguments nécessaires en cas d'appel incomplet.
