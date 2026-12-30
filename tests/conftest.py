import pytest
from qte_mm import bot

@pytest.fixture(autouse=True)
def reset_configuration():
    bot.configure()
    yield
    bot.configure()
