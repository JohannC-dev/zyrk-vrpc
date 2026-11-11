> Intégration live locale disponible : [contrat et limites](PRICE_SIGNALS_LIVE.md).
> La première version utilisait une grille de facteurs entiers 2 à 11 ; le moteur
> live accepte maintenant des facteurs de 1,01 à 11 au dix-millième, recherchés
> une fois par couple (direction, facteur) distinct, avec des quotas séparés pour
> les règles globales (128) et ciblées (4 096). Toujours une fenêtre commune et
> SOL uniquement. Les variantes plus générales ci-dessous restent une conception.

# Proposition : signaux de hausse et de chute

Statut : conception relue par Opus 5.5 low, puis amendée. Une seconde revue du
6 novembre 2026 confirme les calculs du prototype historique et les 150 séries
de la requête testée, dans le périmètre des fichiers sources examinés ; voir
[le compte rendu](../audits/price-signals/opus-review.md). Ce n'est pas une
fonctionnalité intégrée au service. La vérification
`python3 scripts/verify-price-signals-design.py` confronte le cœur de l'algorithme
à une recherche exhaustive. Elle ne mesure pas les performances de production.

**Périmètre corrigé après précision utilisateur : rechercher dans trois mois
d'historique, pas seulement surveiller le live.** Les données THP2 restent sur
disque. La section suivante décrit l'architecture historique proposée ; elle
n'a pas été examinée par la revue Opus initiale. Les sections sur les
abonnements, le réarmement et le redémarrage concernent uniquement le live.

## Recherche sur trois mois : index disque et vérification des candidats

La durée maximale d'un mouvement est une heure ; la période de recherche peut
être de trois mois. Ce sont deux paramètres différents. Aucun des deux ne
justifie de charger trois mois de trades ou toutes les séries actives en RAM.

1. Construire progressivement un index dérivé **sur disque**, en lisant les
   opérations THP2 par série et par tranche. Réutiliser `token_days` et ses
   références de blocs pour sélectionner les données. Le nombre de tâches
   simultanées, le cache de blocs et la mémoire de travail ont des budgets.
2. Pour chaque série et jour, enregistrer pour chacun des facteurs proposés la
   durée minimale observée d'une hausse et d'une chute, parmi les mouvements
   d'au plus une heure dont la fin tombe dans ce jour. Garder un témoin par
   minimum pour inspection. Dix facteurs par direction donnent au plus vingt
   minima, **sans multiplier par les durées 15 s, 30 s, etc.** Pas une ligne
   pour chaque trade, chaque alerte ou chaque abonnement.
3. Une recherche lit ces résumés et sélectionne les séries/jours susceptibles
   de répondre. Pour un seuil qui n'est pas dans la grille, utiliser le facteur
   indexé inférieur comme filtre conservateur, puis vérifier le seuil exact.
   Sans facteur inférieur disponible, ne pas éliminer de candidat sur ce critère.
4. Relire les opérations des candidats pour vérifier les bornes temporelles
   exactes et « les deux dans la même fenêtre ». Les minima journaliers séparés
   ne prouvent pas que la hausse et la chute sont proches dans le temps.
   Chercher aussi les combinaisons qui traversent minuit, sans imposer que les
   deux minima appartiennent au même jour. Un préfiltre plus large est acceptable ;
   un préfiltre qui écarte une vraie correspondance ne l'est pas.
5. Ajouter les résumés des nouvelles données et réutiliser l'index pour les
   recherches suivantes. Mettre les résultats de requêtes identiques dans un
   cache disque borné ; ne pas précalculer toutes les combinaisons de paramètres.

Le calcul des minima réutilise le départ admissible le plus récent décrit plus
bas. Pour une opération donnée, c'est la durée minimale de chaque facteur ;
prendre le minimum sur les fins du jour donne le résumé journalier. Le lecteur
charge l'heure précédente au début d'une tranche, ou transporte l'état de la
tranche précédente, pour conserver les mouvements traversant les frontières.
Une recherche finale doit vérifier que **tous** ses points témoins sont dans
l'intervalle demandé ; un minimum journalier peut utiliser un départ extérieur.

L'état de calcul ne porte que sur la série ou le petit lot de séries en cours,
avec au plus une heure de candidats par série. Cela ne garantit toujours pas
que cette heure tienne dans un budget RAM fixe. Pour une série exceptionnellement
chargée, déverser les structures de travail en pages temporaires sur disque,
ou suspendre la tâche en exposant le manque de capacité. Un résultat historique
incomplet ne doit jamais être présenté comme « aucun token trouvé ». Le budget
disque temporaire est lui aussi borné ; la tâche doit pouvoir reprendre.

Le lecteur actuel de l'API prépare une page en parcourant les blocs d'une heure.
L'appeler en boucle pour le backfill ferait relire ces mêmes blocs. Construire
un lecteur batch dédié, avec curseur sur les références de blocs et remise en
ordre fournisseur sous budget, au besoin par tri externe. Le partitionnement
par série peut aussi faire relire un bloc partagé : mesurer les octets réellement
lus et décompressés avant de décider d'un partitionnement temporaire supplémentaire.

Chaque résumé porte la version de l'algorithme, du filtre de montant et les
révisions des heures sources, dont l'heure précédente utilisée comme contexte.
Un changement de source ou de politique invalide les résumés dépendants. Distinguer
explicitement un jour traité sans mouvement, un jour non indexé et une source
incomplète. Publier les résultats par partitions terminées, avec reprise et
couverture de la requête. L'index ne remplace pas les données THP2.

Le coût initial est une lecture et un calcul sur l'historique disponible, avec
de possibles relectures dues au format des blocs. Il ne disparaît pas en bornant
la RAM. Le coût disque permanent de l'index dépend du nombre de couples
série/jour, des témoins et des index de recherche ; « vingt minima » ne signifie
pas vingt enregistrements au total. Mesurer sa taille sur des partitions réelles
avant de lancer les trois mois, puis imposer un budget. Les recherches larges
et les combinaisons fréquentes peuvent encore sélectionner beaucoup de données :
elles doivent être asynchrones, paginées et annulables, sans promesse de réponse
instantanée. Cette architecture et son filtre conservateur nécessitent des tests
supplémentaires, notamment aux frontières de jours et pour les seuils hors grille.

## Comportement proposé

Une hausse de X % signifie `prix_fin / prix_début >= 1 + X/100`.
Les raccourcis 100, 200, …, 1000 % correspondent à des facteurs 2, 3, …, 11.
Une chute s'exprime soit en baisse réelle, entre 0 et 100 % exclus, soit en
division par un facteur : divisé par 2 signifie -50 %, divisé par 11 environ
-90,91 %. Ne jamais afficher « -200 % ». Les deux directions ont des seuils
indépendants. Le moteur utilise des rapports rationnels supérieurs à 1.

Une durée est un **maximum**, pas une comparaison entre deux points espacés
exactement de cette durée. On cherche deux observations ordonnées dont la durée
est inférieure ou égale à D. D peut être n'importe quel nombre entier de secondes
entre 15 et 3600, avec raccourcis 15 s, 30 s, 1, 2, 5, 10, 30 et 60 min.
Le départ à exactement `t-D` est inclus. Deux opérations distinctes au même
timestamp sont ordonnées suivant leur position fournisseur, avec durée nulle.
Cette durée nulle signifie « timestamps fournisseur identiques », pas un
mouvement instantané certifié. Les preuves exposent cette limite de résolution
et leur ordre fournisseur ; un timestamp en millisecondes ne garantit pas
une précision physique à la milliseconde.

Trois modes : hausse, chute, les deux. « Les deux » signifie qu'une hausse et
une chute satisfont chacune leur seuil et leur durée, et que leurs quatre
observations tiennent dans la même fenêtre W, au maximum une heure. W est un
paramètre explicite ; par défaut W = max des deux durées. L'ordre est indifférent
et les mouvements peuvent se chevaucher. Ce n'est pas une promesse de détecter
un motif strict bas/sommet/bas ou sommet/bas/sommet. Ces motifs ordonnés auraient
un contrat et un algorithme distincts. Les preuves des deux mouvements sont
renvoyées pour rendre cette différence visible.

Pour un mode simple, on évalue un mouvement qui se termine sur la nouvelle
opération. Pour « les deux », une jambe peut s'être terminée auparavant ; le
signal arrive lorsque l'autre complète la condition dans W. Il n'est donc pas
nécessaire que le prix actuel soit encore au sommet ou au creux.

Les signaux sont des notifications live sans replay, conformément au service
actuel. Un abonnement ne reçoit pas un ancien résultat à son ouverture. Émettre
une fois à l'entrée dans un épisode satisfaisant la règle, puis réarmer quand
la condition est redevenue fausse. Pour « les deux », l'expiration des preuves
réarme aussi l'épisode. À l'arrivée d'une opération à t, évaluer les anciennes
preuves à t et réarmer si nécessaire **avant** d'intégrer les nouvelles preuves.
Sinon un épisode expiré puis renouvelé dans la même opération ne déclenche pas.
Initialiser l'état de franchissement à l'abonnement pour éviter un faux nouveau
franchissement. Les états de routage et d'épisode font partie du budget mémoire.

## Prix et série

Réutiliser la base des courbes : prix moyen de chaque opération buy/sell du
`breakdown`, `quoteAmount / tokenAmount`. Il s'agit d'un prix observé indicatif,
pas du prix marginal du pool ni d'une simulation d'exécution. Ne pas utiliser
les montants nets d'une transaction multi-opérations. Les champs `priceSol` et
`priceUsd` du fournisseur ne sont pas validés pour cet usage.
L'interface et les résultats indiquent « prix moyen observé des opérations
retenues ». Même avec un filtre de montant, un gros achat suivi d'une petite
vente peut donner des prix moyens différents sur un pool peu liquide.

### Filtrage des montants infimes

Avant les files et les preuves, n'admettre que les opérations valides dont
`quote_raw >= minQuoteRaw[quote_mint]`, avec minimum strictement positif,
configuré et versionné par devise. Pas de conversion USD implicite ni de seuil
numérique identique en unités brutes pour toutes les devises. Une devise sans
politique configurée n'est pas admise. Les valeurs de production restent à
calibrer sur un replay réel ; les valeurs du script sont des fixtures.

Une seule politique de filtre partagée par devise conserve la mutualisation.
Un minimum personnalisé par utilisateur demanderait des files distinctes par
politique et n'entre pas dans cette version. Changer le minimum démarre une
nouvelle époque et remet à zéro files, preuves et épisodes concernés.

Une opération valide sous le minimum est exclue volontairement, comptée et
ne rompt pas la couverture des **opérations retenues**. Elle ne peut servir ni
de départ ni de fin, ni remplacer un candidat. La validation d'identité et
d'ordre précède ce filtre ; le minimum ne doit pas masquer un problème de source.
Le passage du temps continue à expirer les états même sans point admis.
Les résultats portent le minimum appliqué et sa version. Les courbes existantes
incluent aussi les petits trades : leur tracé peut donc différer des mouvements
éligibles aux signaux, ce que l'interface doit expliciter.

Ce filtre empêche un trade exclu de fabriquer un mouvement. Il ne prouve pas
que tout prix retenu représente le marché. Une séquence admise 1 → 12 → 1
satisfait bien les deux mouvements selon le contrat choisi, même si le sommet
n'apparaît qu'une fois. Ne pas présenter ce signal comme une tendance confirmée.
Exiger plusieurs transactions de confirmation serait une autre règle à concevoir.

La recommandation de revue d'interdire un point partagé n'est pas retenue pour
ce mode : elle change la propriété cherchée et les deux preuves maximales ne
suffisent plus. Pour les quatre observations 1, 12, 1, 12, les preuves retenues
peuvent partager la troisième observation, alors qu'une hausse de la première
à la quatrième et une chute de la deuxième à la troisième sont disjointes.
Rejeter les seules preuves retenues manquerait donc une combinaison valide
selon cette nouvelle restriction. Un filtre de qualité se place ici en amont.

Séparer les séries par mint, pool, protocole et devise de cotation. Les décimales
doivent être constantes et validées dans une série. Avec cette condition, elles
s'annulent pour comparer les rapports de prix entre opérations. Ne pas raccorder
automatiquement deux pools ou la migration Pump.fun vers PumpSwap : cela créerait
des mouvements artificiels. Sans identité de pool fiable, la série est
indisponible ; le fallback actuel `poolId = protocol` ne suffit pas pour agréger
plusieurs pools PumpSwap. Un prix nul, un montant nul ou une opération invalide
ne fournit pas un point utilisable et retire la couverture de la série affectée.

L'ordre et les timestamps sont ceux du fournisseur, pas un ordre certifié de
chaîne. Détecter les retours en arrière du temps et invalider la série plutôt
que de faire tourner un algorithme chronologique sur une entrée désordonnée.
Les doublons de transport identifiés ne sont pas de nouveaux points. Une perte
de source, une réécriture, un redémarrage ou une normalisation incomplète change
l'époque de couverture et interdit de combiner des points de part et d'autre.
Si l'erreur permet d'identifier le périmètre, invalider toutes les séries de
ce périmètre. Sans mint, pool ou devise permettant de le borner avec certitude,
invalider globalement le détecteur. Le `RowOutcome` actuel ne donne qu'un nombre
d'opérations ignorées et `Stream::invalidate` retire les garanties globalement.
Une invalidation ciblée demande donc un diagnostic enrichi de la normalisation ;
la première intégration doit rester globale à défaut. Mesurer sa fréquence.

## Calcul partagé : deux files par série, pas par seuil ni par durée

Garder les candidats de la dernière heure dans deux files monotones :

- File basse : dates croissantes et prix strictement croissants. Avant d'ajouter
  un point, supprimer en queue les points plus anciens de prix supérieur ou égal.
- File haute : dates croissantes et prix strictement décroissants. Supprimer en
  queue les points plus anciens de prix inférieur ou égal.

Un ancien point supprimé ne pourra plus être le **départ le plus récent** d'un
mouvement admissible : le nouveau point donne au moins autant d'amplitude, avec
une durée plus courte. Cette domination reste vraie après expiration, puisque
le point dominant expire plus tard. Pour les égalités, garder le plus récent.

Pour chaque nouvelle opération à prix P et temps t :

1. Expirer les candidats strictement antérieurs à `t-3600s`.
2. Avant d'insérer P, pour chaque facteur de hausse R utilisé, chercher par
   dichotomie le dernier candidat de la file basse tel que `prix <= P/R`.
3. Pour chaque facteur de chute R, chercher le dernier candidat de la file haute
   tel que `prix >= P*R`.
4. Chaque recherche donne le mouvement admissible le plus court se terminant
   maintenant. Sa durée répond à **toutes** les limites D pour ce facteur.
5. Mettre à jour les règles partagées et leurs preuves, puis insérer P dans les
   deux files en retirant les candidats dominés.

Exemple : si le départ le plus récent donnant +300 % est à 24 secondes, la
condition est fausse pour 15 s, vraie pour 30 s et pour les durées supérieures.
On n'a pas recalculé la courbe pour chaque durée. Les facteurs sont dédupliqués
entre règles et abonnés. Pour les seuls raccourcis proposés, on cherche au plus
dix facteurs par direction et par opération ; les facteurs personnalisés ont
un quota global explicite. Les règles ciblées ne font travailler que leur série.

Pour une règle « les deux », conserver par série une preuve par direction,
celle dont le **départ est le plus récent**, parmi les mouvements qui ont déjà
satisfait le seuil et la durée de cette jambe. Ne pas remplacer une preuve par
une autre dont le départ est plus ancien même si sa fin est plus récente.
Les deux preuves suffisent : une preuve tient dans `[t-W,t]` exactement lorsque
son départ y tient. Le départ maximal est celui qui expirera le plus tard.
Cette compression convient au mode sans contrainte d'ordre décrit plus haut.
Elle ne suffit pas pour des motifs séquentiels stricts.

## Coût et limites explicites

Soit N le nombre d'opérations valides de la dernière heure sur les séries
suivies, U le nombre de facteurs distincts applicables à une série et R le
nombre de règles normalisées. Les files coûtent O(N) au pire, indépendamment
du nombre de durées et d'utilisateurs. Chaque candidat est ajouté et supprimé
au plus une fois de chaque file. L'entretien est O(1) amorti par opération ;
les recherches coûtent O(U log N_série). La distribution aux règles reste un
coût distinct, O(R_applicable) dans une première version simple, et la livraison
aux clients dépend du nombre de destinataires. Rien de tout cela n'est gratuit.

Les preuves de combinaisons coûtent O(séries × règles combinées applicables).
Les états de franchissement coûtent O(séries × règles applicables), y compris
pour les signaux simples. Compter aussi les tables de hachage, identifiants,
clés de séries, capacités allouées mais inutilisées et timers. Sur des milliers
de petites séries, ces coûts fixes peuvent dépasser les points conservés.
Dédupliquer les règles identiques et ne créer cet état que pour les séries
rencontrées. Borner aussi les règles, les séries, les preuves, les abonnements,
les files de sortie et le travail par lot. Expirer les séries inactives après
une heure avec un ordonnanceur borné, même sans nouveau trade.

**Les files monotones ne garantissent pas une petite mémoire.** Une courbe
strictement montante conserve tous ses points dans la file basse ; une courbe
descendante fait de même dans la file haute. Prévoir un budget global en octets,
un plafond par série et des allocations contrôlées. Une saturation rend le
périmètre concerné `capacity_limited` et retire son état, avec notification et
compteurs. Ne jamais supprimer silencieusement un ancien candidat non dominé
et continuer à annoncer une couverture complète. Éviter une boucle de reset
en plaçant les séries saturées en attente avant une nouvelle admission.

L'exactitude concerne les observations admises dans le budget et dans une
époque de couverture continue. Aucun budget fixe ne promet de traiter un flux
arbitrairement volumineux sans perte. Une limite de CPU provoque également une
indisponibilité explicite, pas une accumulation infinie ni un échantillonnage
silencieux. Les plafonds concrets nécessitent un replay du trafic réel.

Aucune nouvelle copie permanente des courbes, aucune table par combinaison.
Les candidats sont volatils ; seuls les signaux effectivement émis peuvent
être conservés ultérieurement si le produit demande un historique.

Comparer les prix et les seuils sans arrondir les pourcentages affichés.
Avec les quantités i64 positives de `Op`, les comparaisons croisées de prix
tiennent dans u128 ; la multiplication par le numérateur d'un seuil rationnel
peut dépasser cette taille. Borner les numérateurs/dénominateurs de l'API à u64
et utiliser des produits entiers u256 : deux quantités positives i64 et un
facteur u64 occupent moins de 190 bits. Les conversions restent contrôlées.
Le prototype utilise des rationnels Python pour vérifier le raisonnement,
pas pour préjuger du coût de l'implémentation Rust.

## Intégration dans ce dépôt

Le point d'entrée est `Stream::publish_row` dans `src/serve/journal.rs`, après
`ops::row_ops`, avant le tampon JSON limité à 10 000 événements / 32 Mio. Un
moteur Rust unique reçoit les opérations normalisées et les invalidations de
source. Il n'est pas dupliqué dans chaque `SignalsChannel` Phoenix, qui traite
actuellement chaque abonnement séparément pour le volume.

Phoenix enregistre et libère des règles normalisées dans le moteur par un
contrat interne à ajouter. Références avec bail et nettoyage après déconnexion
ou redémarrage pour ne pas conserver des règles orphelines. Une règle ajoutée
en cours de route peut exploiter les files déjà complètes, mais l'historique des
preuves « les deux » n'est pas reconstruit gratuitement : état de préparation
jusqu'à observation des deux jambes ou remplissage de sa fenêtre.

Un flux interne de signaux distinct, borné et séquencé, transmet les résultats
partagés, leur identifiant de règle, leur époque de couverture et les points
témoins à Phoenix. Le poller actuel n'accepte que des opérations de volume ;
ne pas y injecter ces nouveaux objets sans adapter son contrat. Toute perte
de livraison est signalée, sans replay promis, indépendamment de la couverture
du calcul Rust. Prévoir aussi un état de disponibilité par règle/périmètre.

La couverture des prix est limitée à la fenêtre, indépendante de
`sinceCreationComplete`. Un vieux token peut être éligible sans avoir observé
sa création. Après reset, accumuler une fenêtre D complète pour un signal
simple et W pour une combinaison avant de déclarer le détecteur prêt. Le
protocole expose `warming_up`, `ready`, `source_gap`, `capacity_limited`,
`coverageSinceMs` et la raison du reset. Pas de faux franchissement produit
par le seul passage de `warming_up` à `ready`.

La fenêtre utilise `time.ms`, pas l'heure de réception. Contrôler séparément
la fraîcheur des données et exposer le retard. La validité actuelle de 30 s
dans `signalEligible` ne garantit pas une notification en moins de 15 s. Le
collecteur, le lecteur Rust et le poller doivent faire partie de la mesure
de latence de bout en bout avant de promettre un délai de livraison.

Les bougies THP2 actuelles ont une minute de résolution. Elles ne permettent
ni de détecter correctement 15/30 s ni de retrouver l'ordre des extrêmes dans
une minute. La recherche sur trois mois décrite en tête de ce document doit
donc construire ses résumés depuis les opérations THP2 existantes. Les bougies
ne suffisent pas à fabriquer cet index exact.

## Vérification avant implémentation complète

Le script joint vérifie le départ le plus récent et les combinaisons contre
toutes les paires d'un historique de référence, pour plusieurs seuils et
durées. Il inclut égalités, timestamps égaux, expiration exacte, séquences
montantes/descendantes et cas aléatoires reproductibles.
Il vérifie aussi les pics et creux de faible montant exclus, la borne exacte
du minimum et le maintien d'un pic isolé dont le montant est admissible. Il ne
vérifie pas encore les séries multiples, les épisodes, les timers, l'arithmétique
Rust ou les invalidations. Ces tests nécessitent le moteur à implémenter.

Avant livraison : tests du moteur sur resets, ordre invalide, changements de
pool/devise/décimales, dépassements arithmétiques et de capacité ; tests du
contrat et de la reconnexion ; replay réel avec oracle sur des sous-ensembles.
Mesurer RAM maximale, candidats par série, CPU, latence de réception à
notification et périmètres exclus, y compris une série très active et monotone.
Mesurer également les alertes liées à des points isolés avant et après filtre,
les mouvements pertinents exclus et la fréquence des invalidations globales.
Fixer les budgets et minima à partir de ces résultats. Aucune mesure de charge n'est
annoncée dans cette proposition.
