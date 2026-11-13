# Mémoire de `ctx.compute` : estimation contre mémoire réelle

Mesuré le 13 novembre 2026 sur une vraie journée (`coldbench/store`, 24 heures
du 6 au 7 novembre, 22 M trades, **sans fichiers pré-décodés** : chaque heure
lue depuis ses blocs), `compute_bench run` (build release, 2 fils sauf
mention), `COMPUTE_BENCH_MEMORY_MB` comme budget. « Estimation » : le plus
haut `PEAK_ESTIMATE` de l'appel (ce qui est comparé au budget) ; « RSS » :
`ru_maxrss` du processus, qui compte aussi ≈ 150 MiB du processus lui-même
(binaire, lecteur, index).

## Avant

Constantes par groupe (56 o), par accumulateur (32 o, alors qu'un `Acc` en
fait 64), par valeur distincte (10 o), sans les heures en cours de lecture
ni la phase finale (lignes et textes de tous les groupes avant la limite de
lignes). Relevé de la revue : groupBy `[trader, token]` sur la journée,
**1,76 GiB de RSS quand l'estimation atteignait 512 MiB** ; un résultat de
3,76 M lignes refusé (`compute_result_limit`) montait à 3,27 GiB.

## Après

Chaque table et vecteur compté à sa capacité (seaux de hashbrown, octet de
contrôle, en-tête d'allocation), multiplié par 1,25 ; 160 MiB par fil qui
lit une heure scellée depuis ses blocs ; les sorties d'heures en attente de
fusion et les heures en cours ; la phase finale vérifiée avant de construire
les lignes, et la limite de lignes avant les textes.

| Plan | Budget | Issue | Estimation | RSS |
| --- | --- | --- | --- | --- |
| `count` sur la journée, 1 fil | 4 GiB | ok | 343 MiB | 420 MiB |
| `count` sur la journée, 2 fils | 4 GiB | ok | 591 MiB | 669 MiB |
| `count` sur la journée, 4 fils | 4 GiB | ok | 1 085 MiB | 1 135 MiB |
| `[trader, token, quoteMint]`, 3 mesures | 768 MiB | `compute_memory_limit` | 802 MiB | 626 MiB |
| idem | 1 GiB | `compute_memory_limit` | 1 070 MiB | 1 000 MiB |
| idem | 1,5 GiB | `compute_memory_limit` | 1 683 MiB | 1 317 MiB |
| idem, `limit: 10` (4,2 M groupes) | 8 GiB | ok | 2 812 MiB | 2 374 MiB |
| idem sans `limit` (4,2 M lignes) | 8 GiB | `compute_result_limit` avant les textes | 2 812 MiB | 2 307 MiB |

L'estimation reste au-dessus de RSS moins les ≈ 150 MiB du processus, à
20 % près en général (jusqu'à ≈ 30 % au moment d'un refus précoce : des
pages allouées pas encore touchées). Budget retenu : **768 MiB**
(`funrun_proto::compute::COMPUTE_MEMORY_BYTES`), pour le sandbox (plafond de
2 GiB du processus d'un compte, un appel à la fois) et pour
`POST /v1/compute` (un à la fois dans l'orchestrateur par défaut). Avec des
fichiers pré-décodés, une heure coûte sa taille (≈ 10 Mo) au lieu de
160 MiB par fil : la place va aux groupes.

Rejouer : `compute_bench run STORE plan.json --threads 2 --now MS` avec
`COMPUTE_BENCH_MEMORY_MB=…` ; la ligne JSON donne `peak_estimate_mib` et
`max_rss_mib`.
