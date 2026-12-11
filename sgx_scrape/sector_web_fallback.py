from periodic_financial.llm.caller import invoke_structured_llm

from .prompts.sector_fallback import (
    NO_PAIR,
    PAIR_SEPARATOR,
    PAIRS,
    SYSTEM_PROMPT,
    USER_PROMPT,
    SectorPick,
    format_results,
)
from .utils.constant import VALID_PAIRS

import os
import requests

TAVILY_URL = "https://api.tavily.com/search"
MAX_RESULTS = 6
CONTENT_CHARS = 1500


def is_configured() -> bool:
    return bool(os.getenv("TAVILY_API_KEY") and os.getenv("OPENROUTER_API_KEY"))


def search(code: str, short_name: str | None) -> list[dict]:
    query = f'SGX "{code}" {short_name} listed company business' if short_name else f"SGX stock code {code} listed company"
    resp = requests.post(
        TAVILY_URL,
        headers={"Authorization": f"Bearer {os.environ['TAVILY_API_KEY']}"},
        json={"query": query, "search_depth": "advanced", "max_results": MAX_RESULTS},
        timeout=30,
    )
    resp.raise_for_status()
    return [
        {
            "url": result.get("url", ""),
            "title": result.get("title", ""),
            "content": (result.get("content") or "")[:CONTENT_CHARS],
        }
        for result in resp.json().get("results", [])
    ]


def classify(code: str, short_name: str | None) -> tuple[dict | None, str, str | None]:
    """Return (pick, note, matched_company).

    pick is {sector, sub_sector, name, source_url} when the LLM's pair passes every
    check, else None with note saying why. matched_company is set whenever the LLM
    is sure the results are about this listing, even if its pair was rejected, so
    the caller can still reuse the classification of a sibling counter.
    """
    results = search(code, short_name)
    if not results:
        return None, "no search results", None

    answer = invoke_structured_llm(
        pydantic_output=SectorPick,
        system_prompt=SYSTEM_PROMPT,
        user_prompt=USER_PROMPT,
        log_name=f"sector_fallback:{code}",
        input_data={
            "code": code,
            "short_name": short_name or "unknown",
            "pairs": "\n".join(f"- {pair}" for pair in PAIRS),
            "results": format_results(results),
        },
        temperature=0,
        effort="low",
    )
    # The caller is typed dict | list | None; SectorPick always validates to a dict
    if not isinstance(answer, dict):
        return None, "LLM returned nothing usable", None

    if not answer["is_same_listing"]:
        return None, f"results not about this listing ({answer['matched_company'] or 'no match'})", None
    if answer["source_url"] not in {result["url"] for result in results}:
        return None, f"cited URL not in search results: {answer['source_url']}", None

    matched = answer["matched_company"] or None
    if answer["pair"] == NO_PAIR:
        return None, "no pair chosen", matched
    if answer["confidence"] != "high":
        return None, f"confidence {answer['confidence']}: {answer['pair']} ({answer['reason']})", matched

    sector, sub_sector = answer["pair"].split(PAIR_SEPARATOR, 1)
    if (sector, sub_sector) not in VALID_PAIRS:
        return None, f"pair not in VALID_PAIRS: {answer['pair']}", matched

    return {
        "sector": sector,
        "sub_sector": sub_sector,
        "name": matched,
        "source_url": answer["source_url"],
    }, answer["reason"], matched
