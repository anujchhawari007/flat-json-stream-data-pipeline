"""Unit tests for the HSMoE heuristic router (BRD §4.3)."""

from nashalpha.services.nlp.hsmoe_router.router import Expert, HsmoeRouter


def test_routes_disclosure_to_domain_expert():
    r = HsmoeRouter()
    decision = r.route("The registrant hereby acknowledges receipt of the Form 10-K.")
    assert decision.expert == Expert.DOMAIN


def test_routes_numeric_to_numeric_expert():
    r = HsmoeRouter()
    decision = r.route("Revenue grew 23% year over year to $4.2 billion in Q3.")
    assert decision.expert == Expert.NUMERIC


def test_routes_event_to_event_expert():
    r = HsmoeRouter()
    decision = r.route("The FDA approved the new oncology drug on Monday afternoon.")
    assert decision.expert == Expert.EVENT


def test_unrecognised_routes_to_latent():
    r = HsmoeRouter()
    decision = r.route("Management seemed genuinely energetic during the call.")
    assert decision.expert == Expert.LATENT
