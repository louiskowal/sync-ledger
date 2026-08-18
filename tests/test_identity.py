import pytest
from syncledger.identity import identity_key, normalize_email, normalize_phone


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("(679) 793-5298 x523", "6797935298"),   # extension stripped before digits
        ("(679) 793-5298 ext. 523", "6797935298"),
        ("679-793-5298,101", "6797935298"),
        ("+1 (679) 793 5298", "6797935298"),
        ("6797935298", "6797935298"),
        ("555-1234", None),                       # too short to identify anyone
        ("", None),
        (None, None),
    ],
)
def test_phone_normalisation(raw, expected):
    assert normalize_phone(raw) == expected


def test_extension_digits_never_leak_into_the_key():
    """The bug this function exists to prevent.

    A last-10-digits slice taken before stripping the extension yields
    '52985 23' style garbage and the contact matches nothing, so the sync
    creates a duplicate on every single run.
    """
    naive = "".join(c for c in "(679) 793-5298 x523" if c.isdigit())[-10:]
    assert naive != "6797935298"
    assert normalize_phone("(679) 793-5298 x523") == "6797935298"


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("Sam@Example.COM", "sam@example.com"),
        ("  sam@example.com  ", "sam@example.com"),
        ("sam+upwork@example.com", "sam@example.com"),
        ("not-an-email", None),
        ("@example.com", None),
        (None, None),
    ],
)
def test_email_normalisation(raw, expected):
    assert normalize_email(raw) == expected


def test_same_human_different_formats_gets_one_key():
    a = identity_key(email="Sam+news@Example.com")
    b = identity_key(email="sam@example.com")
    assert a == b is not None


def test_email_wins_over_phone():
    """A shared office line is a real collision; a shared mailbox is rarer."""
    colleague_one = identity_key(email="sam@example.com", phone="(679) 793-5298")
    colleague_two = identity_key(email="alex@example.com", phone="(679) 793-5298")
    assert colleague_one != colleague_two


def test_unidentifiable_record_returns_none():
    assert identity_key(email=None, phone=None) is None
    assert identity_key(email="", phone="555") is None
