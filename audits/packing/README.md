# Compression propre de l'historique

Le format JSON de PumpAPI ne fixe pas la taille de notre historique local.
Un premier format binaire Rust, `THP1`, remplace le JSON filtré de l'audit précédent.
Il conserve **tous les champs de cette entrée**, sans perte de précision numérique.
Cela n'annule pas les omissions faites avant, lors du filtrage initial de l'archive
PumpAPI. Les rapports rappellent cette liste de champs retirés.

## Mesure sur les mêmes données

| Heure UTC | Enregistrements vérifiés | JSON compressé + index | Binaire compressé + index |
| --- | ---: | ---: | ---: |
| 14 octobre 2026, 00 h | 1 050 341 | 206 816 569 octets | 130 226 832 octets |
| 3 novembre 2026, 12 h | 605 534 | 126 941 095 octets | 79 780 975 octets |

Une exécution complète par heure, sur cette machine, sans réseau. Chaque bloc
compressé a été décompressé, décodé et comparé à toutes ses valeurs d'entrée avant
écriture. Les rapports JSON adjacents donnent les paramètres et les tailles des
fichiers réellement écrits. La baisse de taille est d'environ 37 % dans les deux
cas. Ce n'est pas un benchmark de vitesse ; le niveau zstd et la disposition des
données changent ensemble. On compare ces deux représentations complètes.

La projection linéaire sur 504 heures donne encore 65,63 Go ou 40,21 Go selon
l'heure choisie. Ce ne sont pas les tailles mesurées de trois semaines. Cette
première version ne valide pas encore la cible de 30 Go, mais les anciennes
projections de 64–104 Go n'étaient pas une borne sur notre format final.

## Encodage et lecture

- Colonnes de champs avec distinction entre champ absent et `null`.
- Dictionnaires de chaînes répétés à chaque bloc, adresses et signatures en bytes.
- Mantisses décimales exactes, échelles et différences entières encodées en varint.
  Les exposants et `-0.0` utilisent un chemin littéral sans arrondi.
- Objets de schéma stable en colonnes ; maps de wallets en listes de paires pour
  éviter une colonne presque vide par wallet.
- Regroupement des enregistrements par mint dans chaque bloc. `_archiveLine`
  reste la provenance fournisseur, jamais un ordre de transaction supposé.
- Compression zstd niveau 9 et index SQLite `(mint, bloc compressé)`.

Les blocs couvrent au maximum 16 384 enregistrements et sont fermés après environ
24 Mio de JSON d'entrée. L'index donne les positions et longueurs à lire dans le
fichier. Le budget comprend cet index, pas uniquement les données compressées.

La requête du token SUSAN sur l'heure du 14 octobre a rendu les mêmes 296 lignes
que l'outil JSON, vérifiées par `cmp`, en 1,761 seconde sur une exécution locale.
Le cache n'a pas été contrôlé. Le décodeur matérialise les blocs correspondants
avant de filtrer les lignes ; cette disposition ne prouve pas une lecture en
quelques secondes sur trois semaines. Une lecture sélective des lignes ou des
blocs par token devra être mesurée pour cette échelle.

## Reproduire

Depuis la racine du worktree, avec les sorties de `pumpapi-audit` déjà présentes :

```sh
cargo run --release --manifest-path token-history/Cargo.toml --bin pumpapi-pack -- \
  pack token-history/data/source-audit/audit-2026-10-14-00 \
  token-history/data/source-audit/nouveau-pack

cargo run --release --manifest-path token-history/Cargo.toml --bin pumpapi-pack -- \
  query token-history/data/source-audit/nouveau-pack \
  Hhw2vhDnhy6KVPUNFgYM4rCHXzZRkAj2nupVkLqnpump
```

`pack` accepte un niveau zstd facultatif en dernier argument. Le répertoire de
sortie doit être neuf. Le rapport de complétion n'apparaît qu'après vérification
du nombre total d'enregistrements et synchronisation des données. Un répertoire
sans rapport n'est pas interrogeable. Ce recompactage n'est pas un importeur
reprenable de production ; les fichiers sources restent nécessaires pour reprendre
après interruption.

Le lecteur refuse les frames tronquées, les varints invalides, les dépassements
de taille et les versions inconnues. Le décodeur borne le nombre de cellules,
la profondeur et les chaînes expansées. Tests de précision, champs inconnus,
maps éparses, requête réelle par mint, données corrompues et complétion refusée
si le nombre de lignes source est incohérent.

## Travail restant pour la base définitive

La compression ne corrige pas l'ordre de chaîne manquant dans PumpAPI. L'archive
reste une observation fournisseur. Il faut valider/enrichir les événements,
définir le schéma économique normalisé et ses identités, puis mesurer le stockage
et la lecture à l'échelle de plusieurs semaines. Aucun calcul TP/SL ajouté et
aucun téléchargement de plusieurs semaines lancé pendant cette expérience.

## Essai de compression plus forte

La même heure du 3 novembre a aussi été recompactée au niveau zstd 19, avec
vérification des 605 534 enregistrements. Total réellement écrit, index compris :
77 190 086 octets, contre 79 780 975 au niveau 9. Le rapport est conservé dans
`2026-11-03-12-level19.json`. Ce réglage seul ne suffit donc pas à atteindre le
budget moyen de 59,52 Mo par heure nécessaire à 21 jours dans 30 Go. Aucun gain
de vitesse ni débit soutenu n'est déduit de cette exécution unique.
