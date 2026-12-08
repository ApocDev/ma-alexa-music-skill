"""The one button that turns live updates on.

Everything else about push is framework-free and tested. This file is not: it
needs Music Assistant's webserver and its authentication helper, so it is kept
as thin as it can be and holds no logic worth testing in isolation.

The flow follows Music Assistant's own alexa provider: alexapy's `AlexaProxy`
serves Amazon's real login pages through a route on MA's webserver, so a
captcha, a passkey prompt or a two-factor prompt can be answered by hand. An
ACTION entry in the provider settings returns the proxy URL for the browser to
open, and the sign-in finishes in the background once Amazon reports success.

Two reasons to copy it rather than invent something. It is a flow the operator
has already met if they have ever set up the upstream alexa provider, and
proxying Amazon's login is genuinely hard to get right, so the fewer novel
parts the better.

Where this diverges from upstream is the point of the whole exercise. MA's
provider finishes by saving the cookie and discards `login.access_token`.
That token is the only thing that can authorise a push stream, and it exists
precisely because the proxy walked the PKCE pages to get it, so here it is
handed to `PushAuth` to be registered and kept.
"""

from __future__ import annotations

import asyncio
import secrets
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from . import alexapy_compat, push_auth

if TYPE_CHECKING:
    from music_assistant.mass import MusicAssistant

# Routes on MA's webserver, live only for the duration of one sign-in.
#
# Each sign-in gets PROXY_ROOT plus a random token as its base, which the proxy
# rewrites Amazon's URLs to point at, so it keeps its trailing slash. The proxy
# fills in the saved Amazon password, so the token keeps it off a guessable
# path. What is registered is the base plus "*": one entry, any method,
# matching every page underneath.
PROXY_ROOT = "/ma_alexa/auth/proxy/"

# How long the proxy waits for someone to finish signing in.
SIGN_IN_TIMEOUT = 600

_SUCCESS_HTML = (
    "<html><body><h2>Signed in to Amazon.</h2>"
    "<p>You can close this tab.</p></body></html>"
)


def proxy_path(token: str) -> str:
    """The base path one sign-in's proxy is served under."""
    return f"{PROXY_ROOT}{token}/"


# Amazon serves one page holding two forms, and which panel is expanded is
# decided by its own JavaScript from the path. alexapy starts the login at
# `/ap/register`, so an existing customer is shown "Create account" first.
#
# That is not merely untidy. alexapy's autofill matches inputs by `name`, and
# both forms have inputs named `email` and `password`, so the account password
# is filled into the *create account* form as well. The primary button on that
# panel then reads CREATE YOUR AMAZON ACCOUNT, and pressing it is a plausible
# thing for someone to do when it is the only button on screen.
REGISTER_FORM = "ap_register_form"
SIGNIN_PATH = "/ap/signin"


async def _prefer_signin_page(proxy: Any, login: Any, logger: Any) -> None:
    """Start the login on the sign-in panel, and defuse the other one.

    Two independent measures, because the first cannot be verified from here.
    Which panel Amazon expands is chosen client side, so a server-side fetch of
    either path returns the same markup and proves nothing; only a browser can
    settle it. The second measure therefore has to stand on its own.

    1. Point the proxy at `/ap/signin` rather than `/ap/register`, carrying the
       PKCE query across unchanged. The query is what makes this an
       authorization request at all: yarl's `with_path` drops it, and losing it
       turns the whole flow into an ordinary sign-in that mints no token.

    2. Empty the create-account form on every page that has one, so the
       password is not sitting in it whichever panel opens. Nothing is removed:
       deleting the form outright would be tidier and would also break the
       script that toggles between the two.
    """
    from yarl import URL

    try:
        start = URL(str(login.start_url))
        await proxy.change_host_url(
            start.with_path(SIGNIN_PATH).with_query(start.query)
        )
    except Exception as err:  # noqa: BLE001 - a nicer landing page is optional
        logger.debug("could not redirect the login page: %s", type(err).__name__)

    # change_host_url resets stored data, so alexapy's autofill is put back
    # rather than assumed to have survived, and ours is added after it: dicts
    # preserve insertion order, so this runs on the filled html and not before.
    existing = dict(getattr(proxy, "modifiers", {}) or {})
    existing.setdefault("autofill", _noop)
    existing["ma_alexa_clear_register_form"] = _clear_register_form
    proxy.modifiers = existing


def _noop(html: str) -> str:
    return html


def _clear_register_form(html: str) -> str:
    """Take the prefilled credentials back out of the create-account form."""
    try:
        from bs4 import BeautifulSoup
    except ImportError:  # pragma: no cover - bs4 arrives with alexapy
        return html

    if REGISTER_FORM not in html:
        return html
    try:
        soup = BeautifulSoup(html, "html.parser")
        form = soup.find("form", id=REGISTER_FORM)
        if form is None:
            return html
        for tag in form.find_all("input"):
            if tag.get("name") in ("email", "password", "customerName"):
                tag["value"] = ""
        return str(soup)
    except Exception:  # noqa: BLE001 - never break the login over cosmetics
        return html


async def sign_in(
    mass: MusicAssistant,
    auth: push_auth.PushAuth,
    *,
    on_url: Callable[[str], None],
    url: str,
    email: str,
    password: str,
    otp_secret: str,
    cookie_path: str,
    logger: Any,
) -> push_auth.AuthState:
    """Run the interactive Amazon sign-in and keep what it produces.

    `on_url` receives the proxy URL once it is ready to be opened. This
    returns after the person finishes signing in, or after SIGN_IN_TIMEOUT.

    Returns the resulting state rather than raising, because this is rendered
    straight into a settings page and an operator needs to be told what to do
    next, not handed a traceback.
    """
    try:
        from aiohttp import web
        from alexapy import AlexaLogin, AlexaProxy
    except ImportError as err:  # pragma: no cover - hard dependencies
        return push_auth.AuthState(
            detail=f"Live updates are unavailable: {err}", needs_login=True)

    def _build(secret: str) -> Any:
        return AlexaLogin(
            url=url or "amazon.com",
            email=email,
            password=password,
            otp_secret=secret,
            outputpath=lambda path: path,
            # The default, restated because it is load-bearing. It is what
            # points the login at the PKCE pages that mint the token; without
            # it this whole flow would end with a cookie and nothing else.
            oauth_login=True,
        )

    # A bad two-factor seed raises out of the constructor, before any of the
    # error handling below is in scope, and pyotp's message ("Non-base32 digit
    # found") names the symptom and nothing an operator can act on.
    #
    # An unusable seed is also not a reason to refuse to sign in. The proxy
    # puts Amazon's real pages in front of a person, so a six digit code can
    # simply be typed; the seed only exists to save them that. So the failure
    # is downgraded to signing in without it.
    try:
        login = _build(otp_secret)
    except Exception as err:  # noqa: BLE001 - reported, not raised
        logger.info(
            "the saved two-factor secret is not a valid TOTP seed (%s); "
            "signing in without it, so Amazon will ask for a code",
            type(err).__name__)
        try:
            login = _build("")
        except Exception as build_err:  # noqa: BLE001
            return push_auth.AuthState(
                detail=f"Could not start the sign-in: {build_err}",
                needs_login=True,
            )

    path = proxy_path(secrets.token_urlsafe(16))
    proxy_url = f"{mass.webserver.base_url.rstrip('/')}{path}"
    proxy = AlexaProxy(login, proxy_url)
    await _prefer_signin_page(proxy, login, logger)
    signed_in = asyncio.Event()

    async def handler(request: web.Request) -> Any:
        response = await proxy.all_handler(request)
        if "Successfully logged in" in getattr(response, "text", ""):
            # `proxy.all_handler` has already captured the token onto `login`.
            signed_in.set()
            return web.Response(text=_SUCCESS_HTML, content_type="text/html")
        return response

    # One wildcard route, any method. Amazon's login is not two URLs: a
    # two-factor challenge lands on /ap/cvf/verify, a captcha somewhere else
    # again, and each unregistered path is a 404 in the middle of a sign-in
    # that was otherwise working. Music Assistant's own alexa provider used to
    # register only the base path and /ap/signin/*, and had that gap.
    #
    # The catch-all matches a route whose path ends in "/*" by prefix, and a
    # method of "*" against anything, so this one entry covers every page the
    # flow can visit.
    unregister = mass.webserver.register_dynamic_route(f"{path}*", handler, "*")
    try:
        on_url(proxy_url)
        try:
            await asyncio.wait_for(signed_in.wait(), SIGN_IN_TIMEOUT)
        except TimeoutError:
            await push_auth.close_quietly(login)
            return push_auth.AuthState(
                detail="Sign-in timed out or was abandoned. Nothing changed.",
                needs_login=True)

        if not await login.test_loggedin():
            await push_auth.close_quietly(login)
            return push_auth.AuthState(
                detail="Amazon did not complete the sign-in. Nothing changed.",
                needs_login=True,
            )

        # Save the session too. It is the same file the REST side already
        # reads, so a sign-in done for push also refreshes the credentials
        # everything else runs on, and an expiring cookie stops being a second
        # thing the operator has to think about.
        await alexapy_compat.save_cookies(login, cookie_path)

        state_ok = await auth.adopt(login)
        if not state_ok:
            # The login itself worked; only the push registration did not. The
            # cookie above is still worth keeping, so the login is not closed.
            logger.info("signed in, but live updates could not be registered")
        return auth.state
    except Exception as err:  # noqa: BLE001 - rendered, not raised
        await push_auth.close_quietly(login)
        logger.debug("sign-in failed: %s", type(err).__name__)
        return push_auth.AuthState(
            detail=f"Sign-in failed: {err}", needs_login=True)
    finally:
        unregister()
