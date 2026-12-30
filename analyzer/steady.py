#!/usr/bin/env python3
"""
steady.py - two things that people ask about a validator before they stake with it (v1.0, 2026-12-30)

Has it ever raised what it takes, and was it offline lately? The long answers are record.commission_record and
record.uptime (automation/epochs.py). Here are the short ones, so that cards.json, the summary of the network and
the site mean the same by them.
"""

from datetime import date

WATCHED_DAYS = 30                             # "not one outage" says little about a validator that came last week


def raised(commission_record):
    """True: the commission on rewards or on MEV went up at least once since May 2024, False: neither did, None: its past is not known."""
    if not commission_record:
        return None
    return bool(commission_record.get("last_raise") or commission_record.get("mev_last_raise"))


def outages(uptime):
    """How often it was offline in the last 90 days, None while SONDA has watched it for less than a month."""
    if not uptime or not uptime.get("since") or not uptime.get("as_of"):
        return None
    days = (date.fromisoformat(uptime["as_of"][:10]) - date.fromisoformat(uptime["since"][:10])).days
    return uptime.get("outages_90d") if days >= WATCHED_DAYS else None


def no_fees_steady(commission, mev_commission, commission_record, uptime):
    """It takes nothing from its stakers, has never raised either commission and was not offline in the last 90 days."""
    return commission == 0 and not mev_commission and raised(commission_record) is False and outages(uptime) == 0
