import shopify
from six.moves import urllib
import json
from tap_shopify.exceptions import RetryableAPIError

import singer
LOGGER = singer.get_logger()

# Shopify's GraphQL Admin API reports its own server-side failures as an
# `INTERNAL_SERVER_ERROR` code in the response body instead of a 5xx status
# (https://shopify.dev/docs/api/usage/response-codes), so the HTTP request
# itself succeeds. These are transient and should be retried like a 5xx.
RETRYABLE_GRAPHQL_ERROR_CODES = frozenset(("INTERNAL_SERVER_ERROR",))
INTERNAL_ERROR_MESSAGE_PREFIX = "Internal error"


def format_graphql_errors(errors):
    """Build a readable message from a GraphQL `errors` payload."""
    if not isinstance(errors, list):
        return str(errors)
    messages = []
    for error in errors:
        if not isinstance(error, dict):
            messages.append(str(error))
            continue
        message = error.get("message", str(error))
        extensions = error.get("extensions") or {}
        code = extensions.get("code")
        request_id = extensions.get("requestId")
        if code:
            message = f"[{code}] {message}"
        if request_id and request_id not in message:
            message = f"{message} (Request ID: {request_id})"
        messages.append(message)
    return "; ".join(messages)


def is_retryable_graphql_error(error):
    if not isinstance(error, dict):
        return False
    code = (error.get("extensions") or {}).get("code")
    if code in RETRYABLE_GRAPHQL_ERROR_CODES:
        return True
    return str(error.get("message", "")).startswith(INTERNAL_ERROR_MESSAGE_PREFIX)


def raise_for_retryable_graphql_errors(result, context=None):
    """Raise RetryableAPIError if a GraphQL response carries a Shopify internal error.

    Non-retryable errors are left for the caller to handle.
    """
    errors = result.get("errors") if isinstance(result, dict) else None
    if not isinstance(errors, list):
        return
    if any(is_retryable_graphql_error(error) for error in errors):
        message = f"Shopify GraphQL internal error: {format_graphql_errors(errors)}"
        if context:
            message = f"{message} ({context})"
        LOGGER.warning("%s -- backing off", message)
        raise RetryableAPIError(message)


def raise_for_retryable_graphql_body(body, variables=None):
    """Check a raw GraphQL response body for Shopify internal errors.

    Bodies that are not JSON are left for the caller to handle, as before.
    """
    try:
        result = json.loads(body)
    except ValueError:
        return
    context = f"variables: {json.dumps(variables)}" if variables else None
    raise_for_retryable_graphql_errors(result, context=context)

class GraphQL:
    def __init__(self):
        self.endpoint = shopify.ShopifyResource.get_site() + "/graphql.json"
        self.headers = shopify.ShopifyResource.get_headers()

    def merge_headers(self, *headers):
        merged_headers = {}
        for header in headers:
            merged_headers.update(header)
        return merged_headers

    def execute(self, query, variables=None, operation_name=None):
        endpoint = self.endpoint
        default_headers = {"Accept": "application/json", "Content-Type": "application/json"}
        headers = self.merge_headers(default_headers, self.headers)
        data = {"query": query, "variables": variables, "operationName": operation_name}

        req = urllib.request.Request(self.endpoint, json.dumps(data).encode("utf-8"), headers)

        try:
            response = urllib.request.urlopen(req)
            body = response.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500:
                LOGGER.info("Received %s -- backing off", e.code)
                raise RetryableAPIError(e)
            raise e from e
        except urllib.error.URLError as e:
            raise RetryableAPIError(e)
        except ConnectionResetError as e:
            raise RetryableAPIError(e)
        # Shopify reports internal errors in the body of a successful request
        raise_for_retryable_graphql_body(body, variables)
        return body

    @staticmethod
    def execute_with_context(endpoint, headers, query, variables=None, operation_name=None):
        """
        Execute a GraphQL request using pre-fetched endpoint and headers.
        Thread-safe: does not read or modify the global Shopify session.
        Raises RetryableAPIError for 429, 5xx, URLError, ConnectionResetError
        and Shopify internal errors reported in the response body.
        Returns the response body as a string.
        """
        default_headers = {"Accept": "application/json", "Content-Type": "application/json"}
        merged = dict(default_headers)
        merged.update(headers)
        data = {"query": query, "variables": variables, "operationName": operation_name}
        req = urllib.request.Request(endpoint, json.dumps(data).encode("utf-8"), merged)
        try:
            response = urllib.request.urlopen(req)
            body = response.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500:
                LOGGER.info("Received %s -- backing off", e.code)
                raise RetryableAPIError(e)
            raise e from e
        except urllib.error.URLError as e:
            raise RetryableAPIError(e)
        except ConnectionResetError as e:
            raise RetryableAPIError(e)
        # Shopify reports internal errors in the body of a successful request
        raise_for_retryable_graphql_body(body, variables)
        return body
