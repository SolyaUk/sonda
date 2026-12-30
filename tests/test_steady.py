"""Has a validator ever raised its commission, and was it offline lately: the same answer in every file."""

import solana_analyzer
import split_snapshot
import steady
from solana_analyzer import NodeInfo

NEVER, ONCE, ONCE_MEV = ({"from_epoch": 613, "changes": 1, "max": 7, "last_raise": a, "mev_max": 8, "mev_last_raise": b} for a, b in ((None, None), ([900, 0, 5], None), (None, [834, 7, 8])))


def watched(since, outages=0):
    return {"since": since, "as_of": "2026-12-30T11:29+00:00", "online_90d_pct": 99.9, "outages_90d": outages}


def test_the_short_answers():
    assert [steady.raised(x) for x in (NEVER, ONCE, ONCE_MEV, None)] == [False, True, True, None]
    assert [steady.outages(x) for x in (watched("2026-05-25", 3), watched("2026-11-30"), watched("2026-12-01"), None)] == [3, 0, None, None]      # a month, a day less
    good = (0, 0, NEVER, watched("2026-05-25"))
    assert steady.no_fees_steady(*good) and steady.no_fees_steady(0, None, *good[2:])            # it does not take tips at all
    for bad in ((1, 0, *good[2:]), (0, 100, *good[2:]), (0, 0, ONCE, good[3]), (0, 0, None, good[3]), (0, 0, NEVER, watched("2026-05-25", 1)), (0, 0, NEVER, watched("2026-12-20")), (None, 0, *good[2:])):
        assert not steady.no_fees_steady(*bad), bad


def test_the_summary_counts_those_that_vote():
    def node(vote, down=False, commission=0, record=NEVER):
        return NodeInfo(identity_pubkey=f"identity of {vote}", role="validator", is_validator=True, vote_account=vote, delinquent=down, stake_percentage=1,
                        commission=commission, mev_commission=None, commission_record=record, uptime=watched("2026-05-25"))

    def figure(records, cluster="mainnet-beta"):
        a = object.__new__(solana_analyzer.SolanaNetworkAnalyzer)
        a.cluster, a.geo_data, a.vote_credits_max, a.vote_credits_max_prev = cluster, {}, None, None
        return a._val_metrics(records, records)["no_fees_steady"]

    people = [node("a"), node("b"), node("down", down=True), node("paid", commission=5), node("raised", record=ONCE)]
    assert figure(people) == 2
    assert figure(people, "testnet") is None                                                     # nobody pays for test tokens
    assert figure([node("a", record=None)]) is None                                              # the record is not there yet: not 0


def test_what_the_front_page_asks_of_every_validator():
    full = {"role": "validator", "dz_connected": True, "dz_multicast_publisher": True, "bam_node": "fra-1", "sfdp_state": "Approved", "uptime": watched("2026-05-25", 2), "commission_record": ONCE,
            "commission_ahead": {"from_pct": 0, "to_pct": 95, "from_epoch": 1125}, "votes": {"admitted": True, "previous": {"admitted": False}}, "skip_rate": 2.5}
    bare = {"role": "validator-inactive", "dz_connected": True, "dz_multicast_publisher": None}
    off = {"role": "co-hosted", "dz_connected": False, "votes": {"admitted": False, "previous": None}, "uptime": watched("2026-12-20"), "commission_record": NEVER}
    table = split_snapshot.cards([{"vote_account": v, "identity_pubkey": v, "activated_stake_lamports": s * 10**9, **r} for v, s, r in (("full", 3, full), ("bare", 2, bare), ("off", 1, off))], {})
    names = ("in_gossip", "dz", "bam", "sfdp", "outages_90d", "raised", "commission_from_pct", "admitted", "admitted_last", "skip_pct")
    assert table["fields"][-len(names):] == names and all(len(row) == len(table["fields"]) for row in table["rows"])
    assert [tuple(row[-len(names):]) for row in table["rows"]] == [(True, 2, True, "Approved", 2, True, 0, True, False, 2.5),
                                                                   (False, 1, False, None, None, None, None, None, None, None),
                                                                   (False, 0, False, None, None, False, None, False, None, None)]
