# Guide de mise en production

## Adresses en clair dans les trames (fin des lectures dans `addrs.bin`)

### Ce qui change

Avant, une trame de `blocks*.t2` ou de `wallets.t2` gardait pour chaque
adresse un numéro, et la vraie adresse se trouvait dans `addrs.bin`. Une
lecture à froid devait donc aller chercher chaque adresse dans ce fichier, une
par une : sur le token le plus actif, 59 s sur 88 s.

Maintenant, les trames gardent l'adresse elle-même (32 octets). Une lecture
n'a plus besoin de `addrs.bin`.

- Les nouvelles heures (scellement du collecteur) sont écrites ainsi tout de
  suite.
- Les heures déjà stockées sont réécrites par la recompression de fond qui
  existe déjà (une heure à la fois, priorité basse, plus ancienne d'abord).
  Une heure réécrite a un fichier `blocks-i19-<n>.t2`. Les anciennes heures
  froides (`blocks-z19-<n>.t2`) ne sont plus considérées comme finies : la
  recompression les reprend d'elle-même. Il n'y a rien à lancer.
- Les numéros restent utilisés là où il le faut : `token_days`, l'annuaire
  et les postings de `wallets.t2`, la table `keys`.
- Le lecteur n'a pas changé : il lisait déjà les deux formes. On peut revenir
  à l'ancien binaire à tout moment, il lit les heures réécrites (il les
  recompresserait seulement une fois de plus, sans rien casser).

### Place sur le disque

Mesuré en prod sur 15 heures : les blocs prennent +32,6 %, `wallets.t2`
+10,7 %.

| | avant (30 j) | après (30 j) | après (60 j) |
|---|---|---|---|
| blocs | 27,2 Go | ~36,1 Go | ~72 Go |
| `wallets.t2` | 22,6 Go | ~25,0 Go | ~50 Go |
| historique (total) | 51 Go | ~62 Go | ~124 Go |
| + stockage funrun (plafond) | 50 Go | 50 Go | 50 Go |
| **total** | **~101 Go** | **~112 Go** | **~174 Go** |

Le budget de 200 Go tient, même à 60 jours (environ 26 Go de marge, avant
l'index SQLite et `addrs.bin`).

Pendant la migration, une seule heure est réécrite à la fois : l'ancien et le
nouveau fichier coexistent quelques minutes. Il faut environ **1 Go libre**
en plus de la croissance finale (+11 Go à 30 jours). Vérifier avant :

```sh
df -h /chemin/du/store
```

### Durée

La recompression au niveau 19 coûte à peu près le même temps qu'avant (le
décodage et le réencodage sont rapides devant zstd 19) : de l'ordre de 2 à
3 minutes par heure stockée, sur un seul fil de basse priorité. Pour 30 jours
(720 heures), compter **environ 1 à 1,5 jour** de travail de fond. Le
collecteur ne la lance que quand il est à jour : elle ne le ralentit pas.

### Étapes

1. Déployer le nouveau binaire comme d'habitude (`history2`, `token-api`).
2. Rien d'autre : la recompression de fond démarre seule. Elle écrit dans le
   journal une ligne par heure :
   `{"recompressed": "...", "blocks_bytes": [avant, après], "wallets_bytes": [avant, après]}`.
3. Suivre l'avancement : nombre d'heures encore à réécrire.

   ```sh
   sqlite3 /chemin/du/store/index.sqlite \
     "SELECT count(*) FROM hours WHERE blocks_file NOT LIKE 'blocks-i19%' AND (hour+1)*3600000 <= strftime('%s','now')*1000 - 48*3600000"
   ```

   Le chiffre descend jusqu'à 0.
4. Pour aller plus vite à la main (collecteur **arrêté**, il prend les mêmes
   verrous) : `history2 recompress /chemin/du/store --max-hours 50`. On peut
   l'arrêter et le relancer : il reprend où il en était.

### Si ça s'arrête au milieu

Rien n'est perdu. Une heure est réécrite dans un nouveau fichier, vérifiée,
puis l'index bascule en une seule petite transaction, et l'ancien fichier
est supprimé ensuite. Après un crash, l'heure lit soit l'ancien fichier, soit
le nouveau. Les fichiers temporaires laissés sont nettoyés au démarrage. Une
heure qui échoue est notée dans le journal (`recompression_error`) et
réessayée plus tard ; les suivantes continuent.

### Retour en arrière

Redéployer l'ancien binaire. Il lit tout. Il ne faut rien défaire.
