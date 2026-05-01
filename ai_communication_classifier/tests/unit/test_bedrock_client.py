"""Unit tests for BedrockClassifier — all AWS calls are mocked."""
import json
from io import BytesIO
from unittest.mock import MagicMock, patch

import pytest
from shared.bedrock_client import BedrockClassifier


def _make_bedrock_response(reason_code: str, reason_summary: str) -> dict:
    body_content = json.dumps({"reason_code": reason_code, "reason_summary": reason_summary})
    return {
        "body": BytesIO(
            json.dumps(
                {"content": [{"text": body_content}]}
            ).encode()
        )
    }


@pytest.fixture()
def classifier():
    with patch("shared.bedrock_client.boto3.client") as mock_boto:
        mock_client = MagicMock()
        mock_boto.return_value = mock_client
        c = BedrockClassifier(region="us-east-1")
        c._client = mock_client
        yield c, mock_client


class TestBedrockClassifier:
    def test_classify_happy_path(self, classifier):
        clf, mock_client = classifier
        mock_client.invoke_model.return_value = _make_bedrock_response(
            "Payment Dispute",
            "The seller raised a concern about a missing payment.\nThe charge appears on the platform but not in their account.",
        )
        code, summary = clf.classify("I haven't received my payment yet.")
        assert code == "Payment Dispute"
        assert "\n" in summary or len(summary.split(". ")) >= 2

    def test_normalise_unknown_code_falls_back(self, classifier):
        clf, mock_client = classifier
        mock_client.invoke_model.return_value = _make_bedrock_response(
            "Random Gibberish",
            "Some summary line one.\nSome summary line two.",
        )
        code, _ = clf.classify("some message")
        assert code == "Other Issue"

    def test_normalise_lowercase_code(self, classifier):
        clf, mock_client = classifier
        mock_client.invoke_model.return_value = _make_bedrock_response(
            "payment dispute",
            "Line one.\nLine two.",
        )
        code, _ = clf.classify("payment issue")
        assert code == "Payment Dispute"

    def test_strips_markdown_fences(self, classifier):
        clf, mock_client = classifier
        raw_json = json.dumps(
            {"reason_code": "Shipping Delay", "reason_summary": "L1.\nL2."}
        )
        fenced = f"```json\n{raw_json}\n```"
        body = json.dumps({"content": [{"text": fenced}]}).encode()
        mock_client.invoke_model.return_value = {"body": BytesIO(body)}
        code, _ = clf.classify("my order is late")
        assert code == "Shipping Delay"

    def test_raises_on_unparseable_response(self, classifier):
        clf, mock_client = classifier
        body = json.dumps({"content": [{"text": "not json at all !!!"}]}).encode()
        mock_client.invoke_model.return_value = {"body": BytesIO(body)}
        with pytest.raises(ValueError, match="unparseable"):
            clf.classify("anything")

    def test_fuzzy_match_partial_code(self, classifier):
        clf, mock_client = classifier
        mock_client.invoke_model.return_value = _make_bedrock_response(
            "A Shipping Delay occurred",
            "L1.\nL2.",
        )
        code, _ = clf.classify("order late")
        assert code == "Shipping Delay"
