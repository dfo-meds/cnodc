"""
Provides streamlined support for adding and managing content security policy identifiers.

This is very boring web security stuff. See https://developer.mozilla.org/en-US/docs/Web/HTTP/Guides/CSP

But basically, CSP (Content Security Policy) controls which resources can be loaded by the browser to prevent
attacks.

A CSP is broken down into policy areas:
- default-src is the default if others aren't set
- img-src is for images
- style-src is for style tags
- script-src is for script tags
- object-src for object and embed
- base-uri for the base element

The policy area contains individual directives, which can be:
- 'nonce-X' for a nonce (X is a one-time use specific key that is allowed to be loaded and must be added on to the tag too)
- 'domain.com' for an entire domain (can use * as a wildcard)
- 'self' for content within the same HTML document
- 'none' for nothing at all
- 'sha256-X', 'sha385-X' or 'sha512-X' for hashes where X is the hash
- 'https:' to force HTTPS connections
- 'strict-dynamic' to allow a third-party script to load its own scripts

There are some additional options for some policy areas

"""

import enum

import zirconium as zr
import zrlog
from autoinject import auto, injector

import medsutil.secure


class PolicyArea(enum.Enum):
    """Represents a CSP policy area"""

    SCRIPT = "script-src"
    """ Javascript """

    STYLE = "style-src"
    """ CSS """

    IMAGE = "img-src"
    """ Images """

    OBJECT = "object-src"
    """ Objects and embeds """

    BASE = "base-uri"
    """ Base tag"""

    FRAME = "frame-ancestors"
    """ Iframes """

    CHILD = "child-src"
    """ Nested browsing and worker execution contexts """

    CONNECT = "connect-src"
    """ XHR, fetch requests, web sockets """

    FONT = "font-src"
    """ Fonts """

    MANIFEST = "manifest-src"
    """ Application manifests """

    MEDIA = "media-src"
    """ Media """

    SANDBOX = "sandbox"
    """ Sandbox directives """

    FORM = "form-action"
    """ Forms """

    DEFAULT = "default-src"
    """ Other, if not specified """


@injector.injectable
class CSPRegistry:
    """Manages Content Security Policy headers and caching management."""

    cfg: zr.ApplicationConfig = auto()

    @injector.construct
    def __init__(self):
        self._csp_policies = {x.value: set() for x in PolicyArea}
        self._log = zrlog.get_logger("gcflask.csp")
        self._enabled = self.cfg.as_bool(("gcflask", "csp", "enabled"), default=False)
        self._report_enabled = self.cfg.as_bool(
            ("gcflask", "csp", "report_enabled"), default=True
        )
        self._upstream_enabled = self.cfg.as_bool(
            ("gcflask", "csp", "upstream_enabled"), default=False
        )
        self._upgrade_insecure_requests = self.cfg.as_bool(
            ("gcflask", "csp", "upgrade_insecure_requests"), default=False
        )
        self._report_uri: str | None = self.cfg.as_str(
            ("gcflask", "csp", "report_to"), default=None
        )

    def reset_csp_policy(self, policy_area: PolicyArea | str):
        """Clears all policies stored under the given area."""
        pa: str = (
            policy_area.value if isinstance(policy_area, PolicyArea) else policy_area
        )
        if pa in self._csp_policies:
            self._csp_policies.clear()

    def add_csp_policy(self, policy_area: PolicyArea | str, directive: str):
        """Adds a new content security policy under the given area

        :param policy_area: The policy area to add it under.
        :param directive: A CSP directive
        """
        pa: str = (
            policy_area.value if isinstance(policy_area, PolicyArea) else policy_area
        )

        if pa not in self._csp_policies:
            raise ValueError(f"Invalid CSP policy area: [{policy_area}]")
        if directive not in self._csp_policies[pa]:
            self._csp_policies[pa].add(directive)

    def get_headers(self, _ordered: bool = False) -> dict[str, str]:
        """Builds HTTP headers to add a response based on CSP and caching policies."""

        headers = {}

        csp_directives = []
        upstream_directives = {}

        keys = self._csp_policies.keys()
        # this maintains a stable sort for testing purposes
        if _ordered:
            keys = sorted(keys)

        # Build CSP headers from directives
        for key in keys:
            directives = self._csp_policies[key]
            if not directives:
                continue
            components = " ".join(f"'{x}'" for x in (sorted(directives) if _ordered else directives))
            csp_directives.append(f"{key} {components}")
            if self._upstream_enabled and key != "default-src":
                upstream_directives[key] = components

        # Upgrade insecure requests
        if self._upgrade_insecure_requests:
            csp_directives.append("upgrade-insecure-requests")

        # Report URI
        if self._report_uri:
            csp_directives.append(f"report-to {self._report_uri}")
            # this one is deprecated but still recommended
            csp_directives.append(f"report-uri {self._report_uri}")

        if _ordered:
            csp_directives.sort()

        if self._enabled:
            headers["Content-Security-Policy"] = ";".join(csp_directives)

        if self._report_enabled:
            headers["Content-Security-Policy-Report-Only"] = ";".join(csp_directives)

        # Passes CSP policies to upstream server for reasons I forget (have to look at nginx configuration)
        if self._upstream_enabled:
            for policy_area, up_directives in upstream_directives.items():
                headers[f"X-Upstream-CSP-{policy_area}"] = up_directives

        return headers


@injector.inject
def csp_nonce(policy_area: str, cspr: CSPRegistry = auto()) -> str:
    """Builds a Content-Security-Policy nonce, registers it, and returns the nonce."""
    nonce = medsutil.secure.generate_csp_nonce()
    cspr.add_csp_policy(policy_area, f"nonce-{nonce}")
    return nonce


@injector.inject
def csp_allow(policy_area: str, directive: str, cspr: CSPRegistry = auto()):
    """Adds a CSP for a given directive."""
    cspr.add_csp_policy(policy_area, directive)
    return ""
