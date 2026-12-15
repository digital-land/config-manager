from unittest.mock import patch
import time

import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from application.extensions import db as _db
from application.factory import create_app


@pytest.fixture(scope="session")
def app():
    app = create_app("config.TestConfig")
    app.config["AUTH_JWT_PRIVATE_KEY"] = rsa.generate_private_key(
        public_exponent=65537, key_size=2048
    )
    with app.app_context():
        _db.create_all()
    return app


@pytest.fixture(scope="session")
def client(app):
    with app.test_client() as client:
        with app.app_context():
            yield client


@pytest.fixture
def csv_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "application.blueprints.datamanager.services.csv_import.CACHE_DIR",
        tmp_path / "imports",
    )


@pytest.fixture(autouse=True)
def mock_dataset_typology():
    """Prevent get_dataset_typology from making HTTP calls in tests.

    Defaults to '' (non-geography — no map). Tests that exercise geography
    behaviour patch it explicitly to 'geography'.
    """
    with patch(
        "application.blueprints.datamanager.controllers.transform.get_dataset_typology",
        return_value="",
    ):
        yield


@pytest.fixture
def logged_in_user(client):
    """An Internal Access session for journeys exercising authenticated API calls."""
    with client.session_transaction() as sess:
        sess["user"] = {
            "id": "123",
            "login": "test-user",
            "is_admin": False,
            "auth_provider": "internal-access",
            "expires_at": time.time() + 28800,
        }
    yield
    with client.session_transaction() as sess:
        sess.pop("user", None)
