"""CRM REST reads with the install access token."""
import re

import requests

from tap_hubspot_v2.http_util import (BASE_URL, RetryableError, is_retryable_status, retry_after_seconds, retrying,
                                      timed_request)

# Ids and object type ids in a path, left out of its metrics endpoint.
ID_SEGMENT_PATTERN = re.compile(r"/[0-9][0-9-]*(?=/|$)")


class CrmError(Exception):
    def __init__(self, message, status_code=None):
        super().__init__(message)
        self.status_code = status_code


class CrmAccessError(CrmError):
    """HTTP 403 or 404: the portal or the app's scopes don't allow the read."""


class _RetryableCrmError(CrmError, RetryableError):
    def __init__(self, message, status_code=None, retry_after=None):
        super().__init__(message, status_code)
        self.retry_after = retry_after


def metrics_endpoint(path):
    return ID_SEGMENT_PATTERN.sub("/{id}", path)


class CrmClient:
    def __init__(self, auth, timeout, session=None):
        self.auth = auth
        self.timeout = timeout
        self.session = session or requests.Session()

    @retrying(_RetryableCrmError)
    def _request(self, method, path, params=None, body=None, body_type=dict):
        url = BASE_URL + path
        description = "{} {}".format(method, path)
        response = None
        for attempt in range(2):
            headers = {"Authorization": "Bearer {}".format(self.auth.access_token())}
            response = timed_request(metrics_endpoint(path), description, self.auth.redact, _RetryableCrmError,
                                     self.session.request, method, url, params=params, json=body,
                                     headers=headers, timeout=self.timeout, allow_redirects=False)
            # A token revoked or expired early: refresh once and try again.
            if response.status_code == 401 and attempt == 0:
                self.auth.refresh()
                continue
            break
        if is_retryable_status(response.status_code):
            raise _RetryableCrmError("{} returned HTTP {}".format(description, response.status_code),
                                     response.status_code, retry_after_seconds(response))
        if response.status_code in (403, 404):
            raise CrmAccessError(self.auth.redact("{} failed: HTTP {} {}".format(
                description, response.status_code, response.text)), response.status_code)
        if response.status_code not in (200, 201, 207):
            raise CrmError(self.auth.redact("{} failed: HTTP {} {}".format(
                description, response.status_code, response.text)), response.status_code)
        try:
            data = response.json()
        except ValueError:
            data = None
        if not isinstance(data, body_type):
            raise CrmError("{} returned a body that is not a JSON {}".format(
                description, "object" if body_type is dict else "array"))
        return data

    def _retried(self, method, path, params=None, body=None, body_type=dict):
        failure = None
        try:
            return self._request(method, path, params=params, body=body, body_type=body_type)
        except _RetryableCrmError as exc:
            failure = CrmError(str(exc), exc.status_code)
        raise failure

    def get(self, path, params=None):
        return self._retried("GET", path, params=params)

    def get_list(self, path, params=None):
        """A GET whose body is a JSON array."""
        return self._retried("GET", path, params=params, body_type=list)

    def post(self, path, body):
        return self._retried("POST", path, body=body)

    def get_page(self, path, params=None):
        """(results, the cursor of the next page or None)."""
        data = self.get(path, params)
        results = data.get("results") or []
        after = ((data.get("paging") or {}).get("next") or {}).get("after")
        return results, after

    def paginate(self, path, params=None):
        params = dict(params or {})
        while True:
            results, after = self.get_page(path, params)
            yield from results
            if not after:
                return
            params["after"] = after
