import unittest

from tools.check_project import temporary_workspace
from tools.config import load_settings, read_env_file
from tools.safety import DiagnosticError


class ConfigTests(unittest.TestCase):
    def test_no_fixture_fallback(self):
        with temporary_workspace() as root:
            settings = load_settings(environ={}, root=root)
            with self.assertRaisesRegex(DiagnosticError, "stocks_csv_path_required"):
                settings.require_working_csv()
            settings = load_settings(environ={"STOCKS_CSV_PATH": "tests/fixtures/source/stocks.csv"}, root=root)
            with self.assertRaisesRegex(DiagnosticError, "test_fixture_is_not_a_working_source"):
                settings.require_working_csv()

    def test_working_path_and_environment_precedence(self):
        with temporary_workspace() as root:
            env = root / ".env"
            env.write_text('STOCKS_CSV_PATH=".local/exchange/first.csv"\nWB_WAREHOUSE_ID=1\n', encoding="utf-8")
            settings = load_settings(env, environ={"STOCKS_CSV_PATH": ".local/exchange/new.csv"}, root=root)
            self.assertEqual(settings.require_working_csv(), (root / ".local/exchange/new.csv").resolve())
            self.assertEqual(settings.warehouse_id, 1)

    def test_literal_env_never_executes_or_expands(self):
        with temporary_workspace() as root:
            env = root / ".env"
            env.write_text("STOCKS_CSV_PATH='$(not-a-command)/$HOME.csv'\n", encoding="utf-8")
            self.assertEqual(read_env_file(env)["STOCKS_CSV_PATH"], "$(not-a-command)/$HOME.csv")

    def test_bad_env_is_not_echoed(self):
        with temporary_workspace() as root:
            env = root / ".env"
            env.write_text("PRIVATE_CANARY_WITHOUT_EQUALS", encoding="utf-8")
            with self.assertRaisesRegex(DiagnosticError, "invalid_env_assignment"):
                read_env_file(env)

    def test_production_foreign_and_credential_urls_are_rejected(self):
        for url in ("https://marketplace-api.wildberries.ru", "https://example.com",
                    "http://marketplace-api.essentq.ru", "https://secret@example.com",
                    "https://marketplace-api.essentq.ru/path", "https://marketplace-api.essentq.ru?token=private"):
            with self.subTest(url=url):
                with self.assertRaisesRegex(DiagnosticError, "api_address_outside_training_allowlist"):
                    load_settings(environ={"WB_MARKETPLACE_BASE_URL": url})

    def test_warehouse_is_never_guessed(self):
        self.assertIsNone(load_settings(environ={}).warehouse_id)
        for value in ("-1", "1.5", "private", "0"):
            with self.assertRaisesRegex(DiagnosticError, "invalid_warehouse_id"):
                load_settings(environ={"WB_WAREHOUSE_ID": value})
