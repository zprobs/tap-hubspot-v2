"""
The install access token, refreshed from the configured refresh token. The
tap's CRM REST reads need it, because a client credentials token is scoped to
the app, not the portal: discovery (properties, schemas), the REST streams
(owners, pipelines and the others), the `list_memberships` baseline, the
archived read after a gap, association re-reads and sensitive-column reads.
"""
import requests
import singer

from tap_hubspot_v2.http_util import (BASE_URL, TOKEN_URL, Redactor, RetryableError, is_digits,
                                      is_retryable_status, refresh_at, retry_after_seconds, retrying, timed_request,
                                      token_body, utcnow)

LOGGER = singer.get_logger()

TOKEN_INFO_URL = BASE_URL + "/oauth/v1/access-tokens/{}"


class AuthError(Exception):
    pass


class _RetryableAuthError(AuthError, RetryableError):
    pass


class InstallAuth:
    def __init__(self, client_id, client_secret, refresh_token, timeout, redirect_uri=None, session=None,
                 now=None, redactor=None):
        self.client_id = client_id
        self.client_secret = client_secret
        self.refresh_token = refresh_token
        self.redirect_uri = redirect_uri
        self.timeout = timeout
        self.session = session or requests.Session()
        self._now = now or utcnow
        self._access_token = None
        self._expires = None
        self._hub_id = None
        # Every secret seen this run, rotated refresh tokens and replaced access tokens included.
        self.redact = redactor or Redactor()
        self.redact.add(client_secret, refresh_token)

    def _send(self, endpoint, description, send, *args, **kwargs):
        response = timed_request(endpoint, description, self.redact, _RetryableAuthError, send, *args,
                                 timeout=self.timeout, allow_redirects=False, **kwargs)
        if is_retryable_status(response.status_code):
            raise _RetryableAuthError("{} returned HTTP {}".format(description, response.status_code),
                                      retry_after_seconds(response))
        return response

    @retrying(_RetryableAuthError)
    def _post_refresh(self):
        data = {
            "grant_type": "refresh_token",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "refresh_token": self.refresh_token,
        }
        if self.redirect_uri:
            data["redirect_uri"] = self.redirect_uri
        return self._send("oauth_token", "Refreshing the install token", self.session.post, TOKEN_URL, data=data)

    def refresh(self):
        failure = None
        body = None
        try:
            body = token_body(self._post_refresh())
        except (_RetryableAuthError, ValueError) as exc:
            failure = str(exc)
        if failure is not None:
            raise AuthError(self.redact("Could not refresh the install access token: {}".format(failure)))
        self._access_token = body["access_token"]
        self.redact.add(self._access_token)
        # HubSpot can rotate the refresh token; keep using the newest for this run.
        if isinstance(body.get("refresh_token"), str) and body["refresh_token"]:
            self.refresh_token = body["refresh_token"]
            self.redact.add(self.refresh_token)
        self._expires = refresh_at(self._now(), body["expires_in"])
        if is_digits(body.get("hub_id")):
            self._hub_id = int(body["hub_id"])
        LOGGER.info("Install token refreshed; expires at %s", self._expires.isoformat())

    def access_token(self):
        if self._access_token is None or self._now() >= self._expires:
            self.refresh()
        return self._access_token

    def portal_id(self):
        """The portal (hub id) the install token belongs to."""
        token = self.access_token()
        # The refresh response carries hub_id, so token info, which puts the
        # token in its URL, is asked only for a response without one.
        if self._hub_id is None:
            self._hub_id = self._token_info_hub_id(token)
        return self._hub_id

    @retrying(_RetryableAuthError)
    def _get_token_info(self, token):
        return self._send("oauth_token_info", "Reading the install token's portal", self.session.get,
                          TOKEN_INFO_URL.format(token))

    def _token_info_hub_id(self, token):
        failure = None
        hub_id = None
        response = None
        try:
            response = self._get_token_info(token)
        except _RetryableAuthError as exc:
            failure = str(exc)
        if failure is None and response.status_code != 200:
            failure = "HTTP {}".format(response.status_code)
        if failure is None:
            try:
                hub_id = response.json().get("hub_id")
            except (ValueError, AttributeError):
                hub_id = None
            if not is_digits(hub_id):
                failure = "the response has no hub_id"
        if failure is not None:
            raise AuthError(self.redact("Could not read the install token's portal: {}".format(failure)))
        return int(hub_id)
