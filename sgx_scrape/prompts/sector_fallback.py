from typing import Literal

from pydantic import BaseModel, Field, field_validator

from ..utils.constant import VALID_PAIRS

NO_PAIR = "NONE"
PAIR_SEPARATOR = " | "

PAIRS = sorted(f"{sector}{PAIR_SEPARATOR}{sub_sector}" for sector, sub_sector in VALID_PAIRS)


class SectorPick(BaseModel):
    matched_company: str = Field(
        description="Full name of the company the results describe for this stock code, or empty if none"
    )
    is_same_listing: bool = Field(
        description="True only when the results are about this exact SGX stock code"
    )
    pair: str = Field(
        description="One 'sector | sub_sector' pair copied exactly from the allowed list, or NONE"
    )
    confidence: Literal["high", "medium", "low"]
    source_url: str = Field(
        description="URL copied exactly from the search result that best supports the answer"
    )
    reason: str = Field(description="One sentence on the business and why this pair")

    # A pair outside the list fails validation, so the caller retries or falls back
    @field_validator("pair")
    @classmethod
    def pair_in_allowed_list(cls, pair: str) -> str:
        if pair != NO_PAIR and pair not in PAIRS:
            raise ValueError(f"pair not in the allowed list: {pair}")
        return pair


SYSTEM_PROMPT = """
    You classify companies listed on the Singapore Exchange (SGX) into a fixed
    sector / sub-sector list.

    You get an SGX stock code, the short name SGX shows for it, and web search
    results. Work out which company is listed under that exact stock code, then
    pick the one pair from the allowed list that best describes its main business.

    RULES
    - Only use the search results. Do not rely on memory of the company.
    - The results must be about this exact SGX listing: the stock code matches,
      or the full company name clearly matches the SGX short name. Different SGX
      companies often have similar names. If the results are about a different
      listing, set is_same_listing to false and pair to "NONE".
    - Classify by what the company does to earn most of its revenue, not by its
      name.
    - Real estate investment trusts and property trusts use a REIT pair.
    - source_url must be copied exactly from one of the search results.
    - confidence is "high" only when the listing match is certain and the
      business is clearly described. If unsure, use "medium" or "low", or pick
      "NONE".

    Return the response in the following JSON schema:
    {format_instructions}
"""

USER_PROMPT = """
    SGX stock code: {code}
    SGX short name: {short_name}

    Allowed pairs (sector | sub_sector):
    {pairs}

    Search results:
    {results}
"""


def format_results(results: list[dict]) -> str:
    return "\n\n".join(
        f"[{index}] {result['title']}\nURL: {result['url']}\n{result['content']}"
        for index, result in enumerate(results, 1)
    )
