# Livraison de démonstration

`J1/` reproduit la structure d'une livraison du kit (voir `docs/kit_README.md`) en quelques lignes,
avec des anomalies choisies. Données entièrement synthétiques : domaines `.example`, adresses IP réservées
à la documentation (RFC 5737), téléphones fictifs.

Elle sert à :
- `tests/test_pipeline_local.py` : bronze, silver et gold en local, comptes attendus vérifiés ;
- la CI : `src/exemple.py` et le pipeline lancés en environnement local ;
- la démonstration sur le cluster sans toucher aux vraies zones (`PIPELINE_STOCKAGE`, voir `docs/LOT8_INDUSTRIALISATION.md`).

| Fichier | Lignes | Anomalies volontaires | Attendu en silver |
|---|---:|---|---|
| commandes (2 parts) | 19 + 1 vide | quantité 0, produit `X123`, commande de 2025, ligne au séparateur `;`, pays `Atlantis` sans entrepôt, canal `fax`, `ORD…002` livré deux fois (SHIPPED puis COMPLETED) ; à garder : `"89,00"`, `France`, pays vide déduit de l'entrepôt, client inconnu, quantité 250 | 12 propres, 6 rejets, 1 doublon |
| produits | 9 | `P0006` mal codé, prix négatif, `P00005` extrait deux fois ; `CÂBLAGE` normalisé, `P00002` change de prix le 15/01 (2 versions) | 6 versions, 2 rejets, 1 doublon |
| clients | 8 | `C000007` mal codé, `C0000003` mis à jour (l'ancienne version est un doublon), courriel sans domaine valide, segment vide | 6 propres, 1 rejet, 1 doublon |
| logs web | 8 | ligne illisible, date du 32 janvier | 6 propres, 2 rejets |
