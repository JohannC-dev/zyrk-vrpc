# Revue indépendante des calculs par Opus 5.5 low

Compte rendu du 6 novembre 2026. Revue : <t3-thread://v2/1beba64c-7789-4164-8f4e-18588e13fa9a/thread:delegated-task:command%3Amcp%3A118c3edd-db82-46a2-9ed5-91802b20ba85%3Adelegate-task%3A4b1d2f52-c37d-4202-ae7c-e2442f39c472>

Le texte ci-dessous est conservé tel que reçu. La garantie porte sur les opérations admises dans les fichiers locaux examinés ; elle ne prouve pas que ces fichiers contiennent toutes les opérations ayant un timestamp dans la fenêtre.

## Verdict : oui, je suis d'accord avec le chiffre de 150 séries, dans ce périmètre

J'ai recalculé le résultat de façon indépendante sur **toutes les séries des deux journées**, sans le préfiltre. J'obtiens **exactement les mêmes 150 séries** : 150 en commun, aucune en trop, aucune en moins. Je n'ai trouvé **aucun défaut bloquant** dans les calculs.

## Ce que j'ai exécuté

1. **Recalcul brute-force complet** (`/tmp/psv`, rien n'a été modifié dans le projet). J'ai relu les 48 heures de source et normalisé avec `ops::row_ops`. J'ai réécrit moi-même les filtres : SOL, décimales de cotation 9, token > 0, 0,001 SOL, fenêtre de dates, clé de série.
   - Le seuil est mon propre test par produits croisés en u128 ; je ne réutilise pas `qualifies`.
   - L'algorithme est différent : pour chaque point pris comme point le plus ancien, je cherche la première fin de hausse ×11 et la première fin de chute /11 qui partent de ce point ou d'un point postérieur. La série correspond si les deux tiennent en 15 s.
   - Aucune file, aucune dichotomie, aucun index, aucune référence de bloc n'interviennent.
   - Résultat : `MATCHES 150`, identique à la liste de `query-1.json`. Aucun timestamp ne recule dans l'ordre fournisseur.
   - Ce recalcul confirme à la fois la relecture exacte et l'absence de série perdue par le préfiltre et les références de blocs, pour ce cas (×11, 15 s, mode « les deux »).
2. **Fractions exactes** sur les 5 témoins de `query-1.json` : chaque hausse fait au moins ×11, chaque chute au plus 1/11, les 4 points tiennent en 15 s (entre 9,4 et 13,7 s), sont dans les deux journées, et chaque montant fait au moins 10⁶ lamports.
3. **Tests Rust ciblés** (`cargo test`, cible de build sous `/tmp`) : 2 sur 2 passent.

## Relecture du code

- **`qualifies`** (`examples/price_signal_audit.rs:290`) : correcte. Avec un facteur entier, `floor(a/b) ≥ f` équivaut à `a ≥ f·b`. Le sens hausse/chute est bon, la borne est incluse (+1000 % = ×11, chute /11 = −90,909 %), les montants sont strictement positifs et il n'y a pas de dépassement u128.
- **Files monotones et `latest`** : un point retiré l'est toujours au profit d'un point plus récent et au moins aussi bon (`>=` / `<=`). La condition de qualification est monotone le long de la file, donc la dichotomie est valide. L'expiration `time < r.time − D` accepte bien une durée ≤ D.
- **Combinaison des deux mouvements** (`query_matches:752-766`) : le programme garde, pour chaque sens, le départ le plus récent. Cette condition est nécessaire et suffisante pour que les 4 points tiennent dans [r−D, r]. Les points partagés et l'ordre libre fonctionnent. Après un recul de timestamp, les files et les meilleurs témoins sont bien remis à zéro.
- **Préfiltre** : l'index est construit sur un ensemble plus large (avec l'heure de contexte, toutes les journées de fin, même minimum). Ses minima ne dépassent donc jamais ce que trouve la relecture. Les blocs de référence sont collectés avant le filtre des petits montants. Le filtre `row["mint"]` est sans risque, car chaque opération reprend le mint de sa ligne.

## Réserves (sans effet sur le chiffre)

- **Heure de contexte** : elle sert à l'index, mais pas à la relecture exacte (`query:853`). Un mouvement qui commence le 31 octobre à 23 h n'est donc pas compté. Le README le dit ; c'est un choix de définition.
- **Indépendance limitée** : l'oracle et les tests réutilisent `qualifies` ; seuls mon recalcul et les fractions sont indépendants. Mon recalcul utilise aussi la même normalisation `ops::row_ops` et le même ordre fournisseur (heure, ligne, opération). Les opérations écartées (5 203 non normalisées, 2 379 non admissibles) restent hors de la vérification.
- **Rangement par heure** : 32 opérations sont rangées dans une heure qui n'est pas celle de leur timestamp. Une opération du 2 novembre rangée dans l'heure du 3 novembre 00 h échapperait donc aux deux calculs ; je ne peux pas le vérifier localement. J'ai aussi vu une opération de l'heure de contexte rangée dans une heure des deux journées, sans effet.
- **Autres paramètres** : seule la requête ×11 / 15 s / « les deux » est vérifiée de bout en bout. Pour les autres facteurs et durées, la garantie repose sur la preuve mathématique et les tests, pas sur un recalcul.

## Garantie que je peux donner

Pour ×11 et /11 en 15 s, mode « les deux », sur les opérations SOL normalisées et admises (au moins 0,001 SOL) de ces deux journées, l'ensemble des 150 séries est **exact et complet**. Je l'ai vérifié par un calcul indépendant de toute la chaîne index → préfiltre → relecture, pas par échantillonnage. Ce n'est pas une garantie de couverture de la chaîne elle-même.

