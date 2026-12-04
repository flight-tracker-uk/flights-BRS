"""Google Flights search via fast-flights with consent cookie bypass."""
from __future__ import annotations

import logging
import random
import time
from typing import Optional

from config import CONSENT_COOKIES, CHROME_VERSIONS

logger = logging.getLogger(__name__)

_default_cookie = CONSENT_COOKIES[0]
_default_chrome = CHROME_VERSIONS[0]

# Google sometimes answers with a ~80KB "Verifying..." bot-check page instead of
# results, still as HTTP 200. fast-flights finds no flights in it, so it used to
# be recorded as no_results: about 1 in 60 requests locally, and far more often
# from CI runners. Every real results page (empty or not) has a "Search results"
# section; the check page doesn't. See Fizzy #795.
RESULTS_PAGE_MARKER = "Search results"
VERIFY_ATTEMPTS = 4
# Counts bot-check pages seen this process, for the run report.
verification_pages_seen = 0


class GoogleVerificationError(Exception):
    """Google kept serving its bot-check page instead of results."""


def _get_patched_fetch(cookie_str: str, chrome_version: str, last: dict = None):
    """Create a fetch function with cookies, TLS fingerprint, and forced UK locale."""
    from primp import Client

    def _fetch(params):
        # Force GBP currency and UK English locale
        params["curr"] = "GBP"
        params["hl"] = "en-GB"
        params["gl"] = "uk"

        client = Client(impersonate=chrome_version, verify=False)
        res = client.get(
            "https://www.google.com/travel/flights",
            params=params,
            headers={
                "Cookie": cookie_str,
                "Accept-Language": "en-GB,en;q=0.9",
            },
        )
        if last is not None:
            last["html"] = res.text
        assert res.status_code == 200, f"{res.status_code}"
        return res

    return _fetch


def search_flights(
    from_airport: str,
    to_airport: str,
    date: str,
    adults: int = 1,
    seat: str = "economy",
    max_stops: int = None,
    cookie_str: str = None,
    chrome_version: str = None,
) -> Optional[object]:
    """
    Search Google Flights for one-way flights.

    Returns a fast_flights Result object, or None when Google's results page
    genuinely lists no flights. Raises GoogleVerificationError if Google keeps
    serving its bot-check page, so the caller records an error, which keeps
    the existing data, rather than "no flights" (Fizzy #795).
    """
    global verification_pages_seen
    import fast_flights.core as _core
    from fast_flights import FlightData, Passengers, get_flights

    cookie = cookie_str or _default_cookie
    chrome = chrome_version or _default_chrome
    original_fetch = _core.fetch

    try:
        for attempt in range(VERIFY_ATTEMPTS):
            last = {}
            _core.fetch = _get_patched_fetch(cookie, chrome, last)
            try:
                return get_flights(
                    flight_data=[FlightData(date=date, from_airport=from_airport, to_airport=to_airport)],
                    trip="one-way",
                    seat=seat,
                    passengers=Passengers(adults=adults),
                    max_stops=max_stops,
                )
            except RuntimeError as e:
                if "No flights found" not in str(e):
                    raise
                if RESULTS_PAGE_MARKER in last.get("html", ""):
                    return None  # a real results page with no flights on it
            # Bot-check page: wait briefly, switch fingerprint and cookie, try again.
            verification_pages_seen += 1
            logger.warning(
                f"Google verification page for {from_airport}->{to_airport} {date} "
                f"(attempt {attempt + 1}/{VERIFY_ATTEMPTS})"
            )
            if attempt + 1 < VERIFY_ATTEMPTS:
                time.sleep(2 ** (attempt + 1) + random.uniform(0, 1))
                cookie = random.choice(CONSENT_COOKIES)
                chrome = random.choice(CHROME_VERSIONS)
        raise GoogleVerificationError(
            f"Google served its verification page {VERIFY_ATTEMPTS} times in a row"
        )
    finally:
        _core.fetch = original_fetch
