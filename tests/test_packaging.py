"""Regression test for issue #1: aprsd must not be a direct dependency."""

import importlib.metadata


def test_aprsd_not_a_direct_dependency():
    dist = importlib.metadata.distribution("aprsd-trip-extension")
    requires = dist.metadata.get_all("Requires-Dist") or []
    names = [r.split(";")[0].split(">")[0].split("<")[0].split("=")[0].split("!")[0].split("~")[0].strip().lower() for r in requires]
    assert "aprsd" not in names, requires
