"""Scénarios du benchmark : tous calculent le même indicateur, un seul paramètre change à la fois.

Quatre séries :
- « seul »   : la version de référence + un levier, pour mesurer le gain de chaque optimisation ;
- « cumul »  : les leviers retenus ajoutés un à un, jusqu'à la version optimisée ;
- « retrait »: la version optimisée privée d'un levier, pour mesurer ce que chacun lui apporte ;
- « cache »  : une base lue par plusieurs calculs, avec et sans cache, sur une base bon marché puis coûteuse.

La version naïve est Spark sans réglage de notre part, sauf trois réglages désactivés pour isoler les effets :
AQE (activé par défaut dans Spark 3.5, il corrigerait seul une partie des problèmes mesurés), le broadcast
automatique, et les 200 partitions de shuffle (la valeur par défaut, gardée telle quelle).
"""
from dataclasses import dataclass, field

from src.performance.stockage import nom_mois_compact

# Réglages Spark SQL appliqués avant chaque scénario : rien ne « fuit » d'un scénario au suivant
BASE = {
    "spark.sql.adaptive.enabled": "false",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256MB",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64MB",
    "spark.sql.adaptive.forceOptimizeSkewedJoin": "false",
    "spark.sql.shuffle.partitions": "200",
    "spark.sql.autoBroadcastJoinThreshold": "-1",
}


@dataclass
class Scenario:
    nom: str
    serie: str                    # seul | cumul | retrait | cache
    levier: str                   # reference, format, compression, partitionnement, shuffle, skew, aqe, cache, cumul
    description: str
    disposition: str = "csv_infer"
    strategie: str = "smj"        # smj | broadcast | salage
    sql: dict = field(default_factory=dict)
    sorties: int = 1              # nombre de calculs réalisés sur la même base
    cache: bool = False
    plan: bool = False            # enregistrer le plan explain


def liste(p):
    """Tous les scénarios, dans l'ordre d'exécution."""
    opt = p["optimise"]
    taille = p["aqe_skew"]
    aqe_skew = {"spark.sql.adaptive.enabled": "true",
                "spark.sql.adaptive.coalescePartitions.enabled": "false",
                "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": taille["seuil_octets"],
                "spark.sql.adaptive.advisoryPartitionSizeInBytes": taille["taille_cible"]}
    aqe_coalesce = {"spark.sql.adaptive.enabled": "true", "spark.sql.adaptive.skewJoin.enabled": "false"}
    S = Scenario
    seul = [
        S("naif", "seul", "reference", "CSV, types devinés, jointure sort-merge, 200 partitions, sans cache", plan=True),
        # Format
        S("format_csv_schema", "seul", "format", "CSV avec schéma explicite (pas de lecture pour deviner les types)", "csv_schema"),
        S("format_parquet", "seul", "format", "Parquet snappy", "parquet_snappy"),
        S("format_orc", "seul", "format", "ORC snappy", "orc_snappy"),
        # Compression (Parquet ; snappy = format_parquet)
        S("compression_none", "seul", "compression", "Parquet sans compression", "parquet_none"),
        S("compression_gzip", "seul", "compression", "Parquet gzip", "parquet_gzip"),
        S("compression_zstd", "seul", "compression", "Parquet zstd", "parquet_zstd"),
        # Partitionnement du stockage
        S("stockage_mois_naif", "seul", "partitionnement", "Parquet partitionné par mois, petits fichiers", "parquet_mois_naif"),
        S("stockage_mois_compact", "seul", "partitionnement", "Parquet partitionné par mois, un fichier par mois", "parquet_mois_compact"),
    ]
    # Nombre de partitions de shuffle (Parquet, jointure sort-merge ; 200 mesuré deux fois : écart = bruit de mesure)
    seul += [S(f"shuffle_{n}", "seul", "shuffle", f"{n} partitions de shuffle", "parquet_snappy",
               sql={"spark.sql.shuffle.partitions": str(n)}) for n in (2, 4, 8, 16, 32, 64, 200)]
    seul += [S("aqe_coalesce", "seul", "shuffle", "AQE regroupe seul les 200 partitions", "parquet_snappy", sql=aqe_coalesce)]
    # Skew (Parquet, 200 partitions)
    seul += [
        S("skew_broadcast", "seul", "skew", "Méthode 1 : broadcast de la table de versions", "parquet_snappy", "broadcast", plan=True),
        S("skew_salage", "seul", "skew", "Méthode 2 : salage de la clé chaude", "parquet_snappy", "salage", plan=True),
        S("skew_aqe", "seul", "skew", "Méthode 3 : AQE, réglages par défaut (ne s'applique pas ici, voir le plan)",
          "parquet_snappy", sql=aqe_skew, plan=True),
        S("skew_aqe_force", "seul", "skew", "Méthode 3 bis : AQE forcé à découper (forceOptimizeSkewedJoin)", "parquet_snappy",
          sql={**aqe_skew, "spark.sql.adaptive.forceOptimizeSkewedJoin": "true"}, plan=True),
    ]

    final = nom_mois_compact(opt["compression"])
    reglage_shuffle = {"spark.sql.shuffle.partitions": str(opt["shuffle_partitions"])}
    cumul = [
        S("cumul_broadcast", "cumul", "cumul", "+ broadcast (sur Parquet partitionné)", "parquet_mois_compact", "broadcast"),
        S("cumul_shuffle", "cumul", "cumul", f"+ {opt['shuffle_partitions']} partitions de shuffle", "parquet_mois_compact",
          "broadcast", reglage_shuffle),
        S("optimise", "cumul", "cumul", "version optimisée" + (" (+ AQE)" if opt.get("aqe") else ""), final, "broadcast",
          {**reglage_shuffle, **({"spark.sql.adaptive.enabled": "true"} if opt.get("aqe") else {})}, plan=True),
    ]
    if opt["compression"] != "snappy":    # sinon identique à l'étape précédente (snappy est déjà le défaut)
        cumul.insert(2, S("cumul_compression", "cumul", "cumul", f"+ compression {opt['compression']}", final,
                          "broadcast", reglage_shuffle))
    # Versions « sans un levier » : la version optimisée, un seul réglage défait à chaque fois
    aqe = {"spark.sql.adaptive.enabled": "true"} if opt.get("aqe") else {}
    optimise_sql = {**reglage_shuffle, **aqe}
    retraits = [
        S("retrait_format", "retrait", "format", "optimisée, mais en CSV (schéma explicite)", "csv_schema", "broadcast", optimise_sql),
        S("retrait_partitionnement", "retrait", "partitionnement", "optimisée, mais sans partitionnement par mois",
          f"parquet_{opt['compression']}", "broadcast", optimise_sql),
        S("retrait_broadcast", "retrait", "skew", "optimisée, mais jointure sort-merge (skew non corrigé)", final, "smj", optimise_sql),
        S("retrait_shuffle", "retrait", "shuffle", "optimisée, mais 200 partitions de shuffle", final, "broadcast", aqe),
    ]
    if opt["compression"] != "snappy":
        retraits.append(S("retrait_compression", "retrait", "compression", "optimisée, mais compression snappy",
                          nom_mois_compact("snappy"), "broadcast", optimise_sql))
    if opt.get("aqe"):
        retraits.append(S("retrait_aqe", "retrait", "aqe", "optimisée, mais sans AQE", final, "broadcast", reglage_shuffle))

    # Cache : même base lue par 3 calculs, puis par 1 seul. Base bon marché (Parquet, jointure broadcast : ~1 s à relire)
    # puis coûteuse (CSV : relire et analyser 1,7 Go coûte ~15 s). Le cache doit gagner sur la seconde, pas sur la première.
    cache = []
    for etiquette, disposition, cout in (("", "parquet_snappy", "bon marché"), ("csv_", "csv_schema", "coûteuse")):
        base_cache = dict(disposition=disposition, strategie="broadcast", sql={"spark.sql.shuffle.partitions": "16"})
        cache += [
            S(f"cache_{etiquette}non_3_sorties", "cache", "cache", f"base {cout}, 3 calculs, sans cache", sorties=3, **base_cache),
            S(f"cache_{etiquette}oui_3_sorties", "cache", "cache", f"base {cout}, 3 calculs, avec cache", sorties=3, cache=True, **base_cache),
            S(f"cache_{etiquette}non_1_sortie", "cache", "cache", f"base {cout}, 1 seul calcul, sans cache", sorties=1, **base_cache),
            S(f"cache_{etiquette}oui_1_sortie", "cache", "cache", f"base {cout}, 1 seul calcul, avec cache (inutile)", sorties=1, cache=True, **base_cache),
        ]
    return seul + cumul + retraits + cache
