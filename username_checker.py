"""
Username Availability Checker
==============================
Script éducatif démontrant :
- Génération de combinaisons (2, 3, 4 lettres)
- Requêtes HTTP asynchrones avec aiohttp
- Gestion du Rate Limit
- Sauvegarde des résultats disponibles

Usage :
    pip install aiohttp
    python username_checker.py
"""

import asyncio
import itertools
import string
import time
import aiohttp


# ---------------------------------------------------------------------------
# Configuration — adaptez ces valeurs à votre cible
# ---------------------------------------------------------------------------

API_URL = "https://api.example.com/users/{username}"  # Remplacez par l'URL réelle

# Codes HTTP renvoyés par l'API cible
HTTP_AVAILABLE   = 404   # username libre
HTTP_TAKEN       = 200   # username pris
HTTP_RATE_LIMIT  = 429   # trop de requêtes

OUTPUT_FILE      = "valid.txt"   # fichier de sortie
MAX_CONCURRENT   = 10            # requêtes simultanées (à baisser si ban)
DELAY_BETWEEN    = 0.3           # secondes entre chaque envoi (ajustable)
RETRY_WAIT       = 5.0           # attente en cas de 429 (secondes)
LENGTHS          = [2, 3, 4]     # longueurs de combinaisons à générer
CHARSET          = string.ascii_lowercase  # "abcdefghijklmnopqrstuvwxyz"


# ---------------------------------------------------------------------------
# Headers simulant un navigateur réel
# ---------------------------------------------------------------------------
# Ces en-têtes reproduisent ce qu'envoie Chrome sur Windows.
# Ils permettent de passer les filtres anti-bot basiques (user-agent checks,
# vérification de Accept-Language, etc.).  Pour les protections avancées
# (Cloudflare, Akamai, Datadome) il faut des outils spécialisés.

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept":          "application/json, text/plain, */*",
    "Accept-Language": "fr-FR,fr;q=0.9,en-US;q=0.8,en;q=0.7",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection":      "keep-alive",
    "DNT":             "1",   # Do Not Track (présent dans la plupart des navigateurs)
}


# ---------------------------------------------------------------------------
# Génération des combinaisons
# ---------------------------------------------------------------------------

def generate_usernames(lengths: list[int], charset: str) -> list[str]:
    """
    Retourne toutes les combinaisons de `charset` pour chaque longueur dans `lengths`.

    Exemple pour length=2, charset='ab' → ['aa', 'ab', 'ba', 'bb']
    """
    usernames = []
    for length in lengths:
        # itertools.product génère le produit cartésien : efficace en mémoire
        for combo in itertools.product(charset, repeat=length):
            usernames.append("".join(combo))
    return usernames


# ---------------------------------------------------------------------------
# Vérification d'un seul username
# ---------------------------------------------------------------------------

async def check_username(
    session:   aiohttp.ClientSession,
    username:  str,
    semaphore: asyncio.Semaphore,
    results:   list[str],
) -> None:
    """
    Envoie une requête GET pour `username` et enregistre le résultat si disponible.

    Le sémaphore limite le nombre de requêtes simultanées (MAX_CONCURRENT).
    """
    url = API_URL.format(username=username)

    async with semaphore:
        try:
            await asyncio.sleep(DELAY_BETWEEN)  # pause ajustable pour le rate-limit

            async with session.get(url, headers=HEADERS, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == HTTP_AVAILABLE:
                    print(f"[DISPONIBLE] {username}")
                    results.append(username)

                elif resp.status == HTTP_TAKEN:
                    print(f"[PRIS]       {username}")

                elif resp.status == HTTP_RATE_LIMIT:
                    # L'API nous demande de ralentir
                    print(f"[RATE LIMIT] pause {RETRY_WAIT}s …")
                    await asyncio.sleep(RETRY_WAIT)
                    # On relance la même vérification après la pause
                    await check_username(session, username, semaphore, results)

                else:
                    print(f"[HTTP {resp.status}]  {username}")

        except aiohttp.ClientError as exc:
            print(f"[ERREUR réseau] {username} → {exc}")
        except asyncio.TimeoutError:
            print(f"[TIMEOUT]       {username}")


# ---------------------------------------------------------------------------
# Sauvegarde des résultats
# ---------------------------------------------------------------------------

def save_results(usernames: list[str], filepath: str) -> None:
    """Écrit les usernames disponibles dans `filepath`, un par ligne."""
    with open(filepath, "w", encoding="utf-8") as f:
        f.write("\n".join(usernames))
    print(f"\n{len(usernames)} username(s) disponible(s) sauvegardé(s) dans « {filepath} »")


# ---------------------------------------------------------------------------
# Point d'entrée principal
# ---------------------------------------------------------------------------

async def main() -> None:
    usernames = generate_usernames(LENGTHS, CHARSET)
    print(f"{len(usernames)} combinaisons à vérifier (longueurs {LENGTHS})\n")

    semaphore = asyncio.Semaphore(MAX_CONCURRENT)
    results: list[str] = []

    # Un seul ClientSession partagé = réutilisation des connexions TCP (plus rapide)
    async with aiohttp.ClientSession() as session:
        tasks = [
            check_username(session, username, semaphore, results)
            for username in usernames
        ]
        await asyncio.gather(*tasks)

    save_results(results, OUTPUT_FILE)


if __name__ == "__main__":
    start = time.perf_counter()
    asyncio.run(main())
    elapsed = time.perf_counter() - start
    print(f"Terminé en {elapsed:.1f}s")
