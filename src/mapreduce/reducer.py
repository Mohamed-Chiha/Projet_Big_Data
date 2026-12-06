#!/usr/bin/env python3
"""Reducer (et combiner) Hadoop Streaming : somme des montants par pays.
Hadoop trie la sortie des mappers par clé : les lignes d'un même pays se suivent."""
import sys
from decimal import Decimal


def main():
    courant, total = None, Decimal(0)
    for ligne in sys.stdin:
        pays, montant = ligne.rstrip("\n").split("\t")
        if pays != courant:
            if courant is not None:
                print(f"{courant}\t{total}")
            courant, total = pays, Decimal(0)
        total += Decimal(montant)
    if courant is not None:
        print(f"{courant}\t{total}")


if __name__ == "__main__":
    main()
