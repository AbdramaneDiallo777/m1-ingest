def _est_entier(valeur) -> bool:
    return isinstance(valeur, int) and not isinstance(valeur, bool)


def verifier_station(station: dict) -> list[str]:
    raisons = []
    station_id = station.get("station_id")
    if station_id is None or str(station_id).strip() == "":
        raisons.append("station_id manquant")
    for champ in ("num_bikes_available", "num_docks_available"):
        valeur = station.get(champ)
        if not _est_entier(valeur) or valeur < 0:
            raisons.append(f"{champ} invalide")
    is_renting = station.get("is_renting")
    if not (_est_entier(is_renting) and is_renting in (0, 1)):
        raisons.append("is_renting hors liste")
    return raisons