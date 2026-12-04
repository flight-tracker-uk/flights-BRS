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

# A page with no flights only means "no flights" if Google actually answered
# the search. It often doesn't, and fast-flights can't tell, so these were
# recorded as no_results (Fizzy #795):
#   - a ~80KB "Verifying your request..." bot-check page (HTTP 200) with no
#     "Search results" section at all
#   - a normal-looking results page whose search data (the ds:1 block) is a
#     travel.frontend.flights.ErrorResponse. From GitHub runners this is
#     common: up to ~75% of requests at busy times, far fewer overnight.
# A genuine empty day is a normal page with a real search response.
RESULTS_PAGE_MARKER = "Search results"
ERROR_RESPONSE_MARKER = "flights.ErrorResponse"
# One quick retry: in CI tests, retries 3-10s later recovered only ~15-25% of
# blocked searches, so more attempts just slow the job toward its time limit.
UNAVAILABLE_ATTEMPTS = 2
# Counts of refused searches this process, for the run report.
verification_pages_seen = 0
error_responses_seen = 0


class GoogleUnavailableError(Exception):
    """Google didn't answer the search (bot-check page or ErrorResponse)."""


# Old name, kept so nothing importing it breaks.
GoogleVerificationError = GoogleUnavailableError


def _refusal_kind(html: str) -> Optional[str]:
    """Why a page with no flights isn't a real answer, or None if it is one."""
    if RESULTS_PAGE_MARKER not in html:
        return "verification page"
    if ERROR_RESPONSE_MARKER in html:
        return "error response"
    return None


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

    Returns a fast_flights Result object, or None when Google answered the
    search and there are genuinely no flights. Raises GoogleUnavailableError if
    Google refused the search (bot-check page or ErrorResponse) on every
    attempt, so the caller records an error, which keeps the existing data,
    rather than "no flights" (Fizzy #795).
    """
    global verification_pages_seen, error_responses_seen
    import fast_flights.core as _core
    from fast_flights import FlightData, Passengers, get_flights

    cookie = cookie_str or _default_cookie
    chrome = chrome_version or _default_chrome
    original_fetch = _core.fetch

    try:
        kind = None
        for attempt in range(UNAVAILABLE_ATTEMPTS):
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
                kind = _refusal_kind(last.get("html", ""))
                if kind is None:
                    return None  # Google answered: genuinely no flights
            # Google refused the search: wait briefly, switch fingerprint and cookie, retry.
            if kind == "verification page":
                verification_pages_seen += 1
            else:
                error_responses_seen += 1
            logger.warning(
                f"Google {kind} for {from_airport}->{to_airport} {date} "
                f"(attempt {attempt + 1}/{UNAVAILABLE_ATTEMPTS})"
            )
            if attempt + 1 < UNAVAILABLE_ATTEMPTS:
                time.sleep(2 + random.uniform(0, 1))
                cookie = random.choice(CONSENT_COOKIES)
                chrome = random.choice(CHROME_VERSIONS)
        raise GoogleUnavailableError(
            f"Google refused the search ({kind}) {UNAVAILABLE_ATTEMPTS} times in a row"
        )
    finally:
        _core.fetch = original_fetch
