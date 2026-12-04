from gcflask.csp import CSPRegistry, PolicyArea, csp_nonce, csp_allow
from tests.helpers.base_test_case import BaseTestCase
from autoinject import injector


class TestCSPRegistry(BaseTestCase):

    def setUp(self):
        self.registry = CSPRegistry()

    def test_add_policy(self):
        self.registry.add_csp_policy(PolicyArea.SCRIPT, "self")
        self.assertIn("self", self.registry._csp_policies.get("script-src", []))

    def test_add_policy_str(self):
        self.registry.add_csp_policy("script-src", "self")
        self.assertIn("self", self.registry._csp_policies.get("script-src", []))

    def test_clear_policy(self):
        self.registry.add_csp_policy("script-src", "self")
        self.assertIn("self", self.registry._csp_policies.get("script-src", []))
        self.registry.reset_csp_policy(PolicyArea.SCRIPT)
        self.assertNotIn("self", self.registry._csp_policies.get("script-src", []))

    def test_clear_policy_str(self):
        self.registry.add_csp_policy("script-src", "self")
        self.assertIn("self", self.registry._csp_policies.get("script-src", []))
        self.registry.reset_csp_policy("script-src")
        self.assertNotIn("self", self.registry._csp_policies.get("script-src", []))

    def test_get_headers(self):
        self.registry.add_csp_policy("script-src", "self")
        self.registry.add_csp_policy("script-src", "sha256-foobar")
        self.registry.add_csp_policy("img-src", "self")
        self.registry._upstream_enabled = True
        self.registry._report_enabled = True
        self.registry._upgrade_insecure_requests = True
        self.registry._report_uri = "http://localhost"
        self.registry._enabled = True
        headers = self.registry.get_headers(_ordered=True)
        self.assertEqual(headers.get("Content-Security-Policy", ""), "img-src 'self';report-to http://localhost;report-uri http://localhost;script-src 'self' 'sha256-foobar';upgrade-insecure-requests")
        self.assertEqual(headers.get("Content-Security-Policy-Report-Only", ""), "img-src 'self';report-to http://localhost;report-uri http://localhost;script-src 'self' 'sha256-foobar';upgrade-insecure-requests")
        self.assertEqual(headers.get("X-Upstream-CSP-script-src", ""), "'self' 'sha256-foobar'")
        self.assertEqual(headers.get("X-Upstream-CSP-img-src", ""), "'self'")

    @injector.test_case
    def test_nonce(self):
        x = csp_nonce("script-src")
        self.assertIsInstance(x, str)
        y = injector.get(CSPRegistry)
        self.assertIn(f"nonce-{x}", y._csp_policies.get("script-src", set()))

    @injector.test_case
    def test_allow(self):
        x = csp_allow("script-src", "self")
        self.assertIsInstance(x, str)
        y = injector.get(CSPRegistry)
        self.assertIn("self", y._csp_policies.get("script-src", set()))
