import pytest
from pydantic import ValidationError
from producers.models import SpamDetectionMessage


def test_valid_sms_message():
    msg = SpamDetectionMessage(
        source="sms_spam_collection",
        text="Free entry in 2 a wkly comp",
        label="spam",
    )
    assert msg.source == "sms_spam_collection"
    assert msg.label == "spam"
    assert len(msg.message_id) > 0


def test_valid_enron_message():
    msg = SpamDetectionMessage(
        source="enron_email_dataset",
        sender="phillip.allen@enron.com",
        subject="Meeting",
        text="Let's meet tomorrow.",
        label=None,
    )
    assert msg.label is None


def test_empty_text_fails():
    with pytest.raises(ValidationError):
        SpamDetectionMessage(source="sms_spam_collection", text="   ")