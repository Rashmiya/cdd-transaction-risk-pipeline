import pytest

from cdd_pipeline.spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark("cdd-tests")
    yield session
    session.stop()
