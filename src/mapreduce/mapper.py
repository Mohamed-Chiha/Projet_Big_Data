#!/usr/bin/env python3
"""Mapper Hadoop Streaming : chiffre d'affaires par pays à partir des commandes brutes (CSV).

Mêmes règles de validité que le silver (src/silver/commandes.py), réécrites en Python pur :
le mapper tourne sur les NodeManagers, sans pyspark. Pas de dédoublonnage (il faudrait un
second job MapReduce regroupé par order_id), la version Spark n'en fait donc pas non plus.

Entrée : une ligne CSV. Sortie : pays<TAB>montant, seulement pour les lignes valides non annulées.
Compteurs Hadoop (groupe GlobalTech) : lignes lues, valides, annulées, et un compteur par
motif de rejet (le premier motif rencontré, dans l'ordre des règles du silver).
Usage : mapper.py <debut> <fin>, période attendue de la livraison (ex. 2026-01-01 2026-02-01).
"""
import csv
import io
import re
import sys
from collections import Counter
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from zoneinfo import ZoneInfo

COLONNES = ["order_id", "order_ts", "customer_id", "product_id", "quantity",
            "unit_price_eur", "country", "warehouse_id", "channel", "status"]
STATUTS = {"COMPLETED", "SHIPPED", "CANCELLED", "RETURNED"}
CANAUX = {"web", "edi", "commercial", "partenaire"}
PARIS = ZoneInfo("Europe/Paris")

# Copie de src/common/normalisation.py (PAYS)
PAYS = {
    "FR": "FR", "FRA": "FR", "FRANCE": "FR",
    "DE": "DE", "DEU": "DE", "DEUTSCHLAND": "DE", "GERMANY": "DE", "ALLEMAGNE": "DE",
    "ES": "ES", "ESP": "ES", "ESPAÑA": "ES", "SPAIN": "ES", "ESPAGNE": "ES",
    "IT": "IT", "ITA": "IT", "ITALIA": "IT", "ITALY": "IT", "ITALIE": "IT",
    "GB": "GB", "GBR": "GB", "UK": "GB", "UNITED KINGDOM": "GB", "ROYAUME-UNI": "GB",
    "US": "US", "USA": "US", "UNITED STATES": "US", "ÉTATS-UNIS": "US",
    "PL": "PL", "POL": "PL", "POLSKA": "PL", "POLAND": "PL", "POLOGNE": "PL",
    "CN": "CN", "CHN": "CN", "CHINA": "CN", "CHINE": "CN",
    "BE": "BE", "BEL": "BE", "BELGIQUE": "BE", "BELGIUM": "BE",
    "NL": "NL", "NLD": "NL", "NEDERLAND": "NL", "NETHERLANDS": "NL", "PAYS-BAS": "NL",
}
FORMATS_DATE = ["%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M:%S"]


def texte(v):
    # F.trim de Spark n'enlève que les espaces
    v = v.strip(" ")
    return v or None


def horodatage(v):
    v = v.strip(" ")
    for fmt in FORMATS_DATE:
        try:
            return datetime.strptime(v, fmt)
        except ValueError:
            pass
    if re.fullmatch(r"[0-9]{13}", v):
        return datetime.fromtimestamp(int(v) / 1000, PARIS).replace(tzinfo=None)
    return None


def montant(v):
    try:
        d = Decimal(v.strip(" ").replace(",", "."))
    except InvalidOperation:
        return None
    return d.quantize(Decimal("0.01"), ROUND_HALF_UP) if d.is_finite() else None


def quantite(v):
    v = v.strip(" ")
    return int(v) if re.fullmatch(r"[0-9]+", v) else None


def pays(country, warehouse):
    p = PAYS.get(country.strip(" ").upper())
    if p:
        return p
    w = texte(warehouse)
    if w and re.fullmatch(r"WH-[A-Z]{2}-[0-9]{2}", w):
        return w[3:5]
    return None


def motif_rejet(c, debut, fin):
    """Première règle non respectée, dans l'ordre de src/silver/commandes.py, sinon None."""
    ts = horodatage(c["order_ts"])
    pid = texte(c["product_id"])
    q = quantite(c["quantity"])
    prix = montant(c["unit_price_eur"])
    statut = (texte(c["status"]) or "").upper()
    canal = (texte(c["channel"]) or "").lower()
    if texte(c["order_id"]) is None:
        return "order_id_manquant"
    if ts is None:
        return "order_ts_invalide"
    if ts < debut or ts >= fin:
        return "order_ts_hors_periode"
    if texte(c["customer_id"]) is None:
        return "client_manquant"
    if pid is None or not re.fullmatch(r"P[0-9]{5}", pid):
        return "product_id_invalide"
    if q is None or q <= 0:
        return "quantite_invalide"
    if prix is None or prix <= 0:
        return "prix_invalide"
    if pays(c["country"], c["warehouse_id"]) is None:
        return "pays_inconnu"
    if statut not in STATUTS:
        return "statut_inconnu"
    if canal not in CANAUX:
        return "canal_inconnu"
    return None


def main():
    debut, fin = (datetime.strptime(a, "%Y-%m-%d") for a in sys.argv[1:3])
    compteurs = Counter()
    entree = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace")
    for ligne in entree:
        ligne = ligne.rstrip("\r\n").lstrip("﻿")
        if not ligne.strip():
            compteurs["lignes_vides"] += 1
            continue
        if ligne.startswith("order_id,"):
            compteurs["entetes"] += 1
            continue
        compteurs["lignes_lues"] += 1
        champs = next(csv.reader([ligne]))
        if len(champs) != len(COLONNES):
            compteurs["rejet_ligne_malformee"] += 1
            continue
        c = dict(zip(COLONNES, champs))
        motif = motif_rejet(c, debut, fin)
        if motif:
            compteurs[f"rejet_{motif}"] += 1
            continue
        compteurs["lignes_valides"] += 1
        if c["status"].strip(" ").upper() == "CANCELLED":
            compteurs["commandes_annulees"] += 1
            continue
        ca = quantite(c["quantity"]) * montant(c["unit_price_eur"])
        print(f"{pays(c['country'], c['warehouse_id'])}\t{ca}")
    for nom, n in compteurs.items():
        sys.stderr.write(f"reporter:counter:GlobalTech,{nom},{n}\n")


if __name__ == "__main__":
    main()
