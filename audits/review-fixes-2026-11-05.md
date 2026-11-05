# Corrections des revues du 5 novembre 2026

Les corrections ont été implémentées par des subagents Terra 6.1 en raisonnement
low, puis relues et ajustées dans le thread principal. Les tâches de poursuite
utilisent explicitement le service standard, sans Fast. Aucun commit, push ou
déploiement n'a été effectué.

## Problèmes corrigés

| Constat | Correction et preuve |
| --- | --- |
| Confusion de devise ou de décimales à la finalité | La preuve conserve l'instrument canonique normalisé et le rapprochement vérifie les devises et les échelles. Tests de confusion SOL/USDC et de pool USDC inversé. |
| Anciennes preuves insuffisantes | Migration vers le schéma 3, retrait des publications dérivées et nouvelle vérification des opérations retenues. Le trou de couverture se termine à la migration et ne condamne pas les données futures. |
| Couverture complète malgré des opérations manquantes | Les opérations canoniques sans correspondance participent à la couverture des fenêtres et des cumuls. Les rejets de normalisation, slots sautés et purges conservent les faits d'incomplétude. |
| Couverture USD dépendante du résultat filtré | Les valorisations absentes sont comptées dans toute la fenêtre, avant seuils et pagination. |
| Réutilisation de numéros de publication après purge | Compteur durable mis à jour dans la transaction de publication. Test publier, purger toutes les opérations, puis publier à nouveau. |
| RPC bloquant l'écrivain et l'arrêt | Collecte de preuves sur un thread séparé, écritures sur l'écrivain unique, délai RPC borné et annulation entre requêtes. Test avec serveur RPC bloqué. |
| Reprise et readiness trompeuses | Réessai des erreurs SQLite busy/locked, remontée des erreurs permanentes, propagation des erreurs de lecture de readiness, succès du vérificateur enregistré atomiquement. |
| Journal malformé ou doublons scellés/live | La copie scellée est choisie explicitement. Une ligne malformée enregistre un trou conservateur borné dans le temps et les lignes suivantes restent consommables. |
| Usage perdu, doublé ou retiré des quotas au flush | Compteurs et session persistés dans DETS, admission journalière atomique indépendante des flushes, rapports cumulatifs dédupliqués dans Convex. Tests de concurrence, réponse perdue après commit, redémarrage, snapshot obsolète et incrément tardif après minuit. |
| Rapports non bornés et déduplication sans rétention | Lots de 100, corps HTTP de 32 Kio maximum, fenêtre d'acceptation de 30 jours précédents plus le jour courant. Nettoyage indexé de 500 sessions par exécution. Les rapports expirés restent sur disque et sont signalés. |
| Limites d'abonnements et fuites de ressources | Propriétaire commun aux connexions et abonnements trades/signals, moniteurs libérés à la désinscription et aux sorties des processus. Tests de limite nulle, limite partagée et fermeture du transport. |
| Livraisons multiples de signaux | Un topic d'événements par canal signals, état distinct par abonnement. Tests de chevauchement token/global et absence de répétition. |
| Révocation et autorisations expirées sur sockets ouvertes | Déconnexion diffusée à la synchronisation et à l'expiration du dernier snapshot valide, même pendant une requête bloquée. La synchronisation reprend après une exception de son worker. |
| Données non validées et politique dupliquée | Parsers Key/Event, validateur d'adresses commun, fixture de clé partagée avec TypeScript. Convex fournit les limites effectives ; les defaults du gateway ont été supprimés. Headers de contrat malformés et 401 amont traités explicitement. |
| CI et déploiement | Owner GHCR en minuscules, permission packages limitée au job images, matrice des seuls services modifiés, cache BuildKit par service, healthcheck HTTP réservé à token-api, configuration explicite de GHCR_OWNER. |

La relecture principale a ajouté les corrections du passage de minuit, de
l'expiration des autorisations des sockets, de la reprise du worker de clés,
de l'atomicité de l'état du vérificateur et des trous de couverture non bornés.
Les tests de mutations ont été remplacés par des tests `convex-test`, plutôt
que de considérer un faux stockage comme une preuve transactionnelle.

## Choix conservés après examen

- Les limites des anciens profils Convex restent optionnelles. Les nouveaux
  profils reçoivent des valeurs par défaut ; rendre le champ obligatoire sans
  migration des données existantes casserait ces profils.
- La publication reste une boucle transactionnelle lisible. L'UPSERT des
  totaux renvoie directement le cumul ; une réécriture générale en SQL à
  fenêtres n'était pas nécessaire pour corriger les garanties.
- Le fallback historique à six décimales pour une devise inconnue sans
  opération retenue reste inchangé pour préserver le comportement de l'API.
- Les petites listes constantes OMIT/OMIT_V2, le wrapper de rendu décimal et
  les helpers de sources des exemples/tests n'ont pas fait l'objet d'une
  abstraction supplémentaire. Les refontes proposées sur ces points étaient
  des suggestions de style, sans défaillance fonctionnelle démontrée.
- Le cache BuildKit réutilise les couches, mais il n'y a pas de nouvelle étape
  Rust séparant la compilation des dépendances du code applicatif.

## Vérifications

- Suite Rust complète passée : 58 tests. Les tests d'intégrité et de runtime
  ont aussi été relancés après le bornage des trous de couverture.
- Gateway : format, compilation avec warnings traités comme erreurs et suite
  complète de 28 tests passés.
- Dashboard : les deux projets TypeScript et les 6 tests passent. Installation
  avec lockfile gelé vérifiée. Le build de production Next passe avec le vrai
  binaire Node et l'autorisation des sous-processus locaux.
- `python3 scripts/test-deployment.py`, rendu Docker Compose, `cargo fmt
  --check` et `git diff --check` passent.
- `convex codegen --typecheck enable` ne peut pas terminer sans
  `CONVEX_DEPLOYMENT`. Les imports des nouveaux modules ont été alignés dans
  l'API typée locale, mais la régénération complète avec les composants reste
  à vérifier dans la CI configurée. Aucun service distant n'a été configuré.

Le volume durable du gateway, la procédure de migration des preuves et le
traitement des rapports expirés sont décrits dans `docs/DEPLOY.md`. Les pushes
GHCR et l'ordonnancement effectif des jobs GitHub n'ont pas été exercés ici.
