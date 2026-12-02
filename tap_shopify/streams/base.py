import datetime
import errno
import functools
import math
import sys

import backoff
import pyactiveresource
import pyactiveresource.formats
import simplejson
import singer
from singer import metrics, utils
from tap_shopify.auth import (
    REST_OR_GRAPHQL_HTTP_ERRORS,
    get_valid_access_token,
    refresh_access_token_after_401,
)
from tap_shopify.context import Context
from tap_shopify.exceptions import RetryableAPIError
from requests.exceptions import ConnectionError

LOGGER = singer.get_logger()

RESULTS_PER_PAGE = 175
MIN_PAGE_SIZE = 10

# We've observed 500 errors returned if this is too large (30 days was too
# large for a customer)
DATE_WINDOW_SIZE = 365

# We will retry a 500 error a maximum of 15 minutes before giving up
MAX_TIME = 900

# Errnos often seen when the TCP stack cannot complete a connect (e.g. urllib
# / pyactiveresource) but the problem may be transient (routing blips, VPC).
# Include ECONNRESET: bare ConnectionResetError is OSError, not
# requests.exceptions.ConnectionError, so it is filtered only by this set.
_TRANSIENT_NETWORK_ERRNOS = frozenset(
    (
        errno.ENETUNREACH,  # e.g. Linux 101 "Network is unreachable"
        errno.ENETDOWN,
        errno.ETIMEDOUT,
        errno.EHOSTUNREACH,
        errno.ECONNREFUSED,
        errno.ECONNRESET,
        errno.EPIPE,
        errno.ECONNABORTED,
    )
)


def giveup_oserror_not_transient_network(exc):
    """Backoff giveup: retry only transient connect-style bare OSErrors.

    requests.ConnectionError subclasses OSError; those must keep the prior
    behavior (always retry until max_time), not errno-based giveup.
    Builtin ConnectionResetError is OSError but not requests.ConnectionError.
    """
    if isinstance(exc, ConnectionError):
        return False
    if isinstance(exc, OSError):
        return exc.errno not in _TRANSIENT_NETWORK_ERRNOS
    return False


def is_not_status_code_fn(status_code):
    def gen_fn(exc):
        if getattr(exc, 'code', None) and exc.code not in status_code:
            return True
        # Retry other errors up to the max
        return False
    return gen_fn

def leaky_bucket_handler(details):
    LOGGER.info("Received 429 -- sleeping for %s seconds",
                details['wait'])

def retry_handler(details):
    elapsed = details.get('elapsed', 0)
    exc_info = sys.exc_info()
    exc = exc_info[1] if exc_info[1] else None
    
    error_msg = "Retryable error"
    if exc:
        error_type = exc.__class__.__name__
        
        # Try to get HTTP status code if it's a connection error
        status_code = None
        if hasattr(exc, 'code'):
            status_code = exc.code
        elif hasattr(exc, 'response') and hasattr(exc.response, 'code'):
            status_code = exc.response.code
        
        # Try to extract response body error message
        body_error = None
        if hasattr(exc, 'response') and hasattr(exc.response, 'body'):
            try:
                body = exc.response.body
                # Decode if it's bytes
                if isinstance(body, bytes):
                    body_str = body.decode('utf-8')
                else:
                    body_str = str(body)
                
                # Try to parse as JSON
                try:
                    body_json = simplejson.loads(body_str)
                    # Extract error message from common JSON error formats
                    if isinstance(body_json, dict):
                        body_error = body_json.get('error') or body_json.get('errors') or body_json.get('message')
                        if isinstance(body_error, list):
                            body_error = ', '.join(str(e) for e in body_error)
                except (simplejson.JSONDecodeError, ValueError):
                    body_error = body_str
            except (AttributeError, UnicodeDecodeError):
                pass
        
        # Build error message
        if status_code is None and body_error is None:
            # e.g. RetryableAPIError raised for a GraphQL error found in the response body
            error_msg = f"{error_type}: {exc}"
        else:
            error_msg = f"{error_type} (HTTP {status_code}): {body_error}"
    
    LOGGER.info("%s -- Retry attempt %d after %.2f seconds",
                error_msg, details['tries'], round(elapsed, 2))

#pylint: disable=unused-argument
def retry_after_wait_gen(**kwargs):
    # This is called in an except block so we can retrieve the exception
    # and check it.
    exc_info = sys.exc_info()
    resp = exc_info[1].response
    # Retry-After is an undocumented header. But honoring
    # it was proven to work in our spikes.
    # It's been observed to come through as lowercase, so fallback if not present
    sleep_time_str = resp.headers.get('Retry-After', resp.headers.get('retry-after'))
    yield math.ceil(float(sleep_time_str))

def shopify_error_handling(fnc):
    @backoff.on_exception(backoff.expo,
                          pyactiveresource.connection.ServerError,
                          on_backoff=retry_handler,
                          max_tries=3)
    @backoff.on_exception(backoff.expo,
                          (pyactiveresource.formats.Error,
                           simplejson.scanner.JSONDecodeError,
                           ConnectionError,
                           RetryableAPIError,
                           OSError),
                          giveup=giveup_oserror_not_transient_network,
                          on_backoff=retry_handler,
                          max_time=MAX_TIME)
    @backoff.on_exception(retry_after_wait_gen,
                          pyactiveresource.connection.ClientError,
                          giveup=is_not_status_code_fn([429]),
                          jitter=backoff.random_jitter,
                          on_backoff=leaky_bucket_handler)
    @functools.wraps(fnc)
    def wrapper(*args, **kwargs):
        expiring_token_sent = get_valid_access_token()
        try:
            return fnc(*args, **kwargs)
        except REST_OR_GRAPHQL_HTTP_ERRORS as exc:
            if not refresh_access_token_after_401(exc, expiring_token_sent):
                raise
        return fnc(*args, **kwargs)
    return wrapper

class Error(Exception):
    """Base exception for the API interaction module"""

class OutOfOrderIdsError(Error):
    """Raised if our expectation of ordering by ID is violated"""

class Stream():
    # Used for bookmarking and stream identification. Is overridden by
    # subclasses to change the bookmark key.
    name = None
    replication_method = 'INCREMENTAL'
    replication_key = 'updated_at'
    key_properties = ['id']
    # Controls which SDK object we use to call the API by default.
    replication_object = None
    # Status parameter override option
    status_key = None
    results_per_page = None

    def __init__(self):
        self.results_per_page = Context.get_results_per_page(RESULTS_PER_PAGE)

    def reduce_page_size(self, current_page_size=None):
        """Decrease page size by 20 after a persistent server error.
        Returns the new page size, or None if already at minimum."""
        size = current_page_size or self.results_per_page
        if size <= MIN_PAGE_SIZE:
            return None
        new_size = max(size - 20, MIN_PAGE_SIZE)
        LOGGER.warning(
            "Reducing page size from %d to %d for stream '%s' after server error",
            size, new_size, self.name)
        if current_page_size is None:
            self.results_per_page = new_size
        return new_size

    def get_bookmark(self):
        bookmark = (singer.get_bookmark(Context.state,
                                        # name is overridden by some substreams
                                        self.name,
                                        self.replication_key)
                    or Context.config["start_date"])
        return utils.strptime_with_tz(bookmark)

    def get_since_id(self):
        return singer.get_bookmark(Context.state,
                                   # name is overridden by some substreams
                                   self.name,
                                   'since_id')

    def update_bookmark(self, bookmark_value, bookmark_key=None):
        # NOTE: Bookmarking can never be updated to not get the most
        # recent thing it saw the next time you run, because the querying
        # only allows greater than or equal semantics.
        singer.write_bookmark(
            Context.state,
            # name is overridden by some substreams
            self.name,
            bookmark_key or self.replication_key,
            bookmark_value
        )
        singer.write_state(Context.state)


    # This function can be overridden by subclasses for specialized API
    # interactions. If you override it you need to remember to decorate it
    # with shopify_error_handling to get 429 and 500 handling.
    @shopify_error_handling
    def call_api(self, query_params):
        return self.replication_object.find(**query_params)

    @shopify_error_handling
    def get_next_page(self, page):
        return page.next_page()

    def get_objects(self):
        updated_at_min = self.get_bookmark()

        stop_time = singer.utils.now().replace(microsecond=0)
        date_window_size = float(Context.config.get("date_window_size", DATE_WINDOW_SIZE))

        # Page through till the end of the resultset
        while updated_at_min < stop_time:
            # Bookmarking can also occur on the since_id
            since_id = self.get_since_id() or 1

            if since_id != 1:
                LOGGER.info("Resuming sync from since_id %d", since_id)

            # It's important that `updated_at_min` has microseconds
            # truncated. Why has been lost to the mists of time but we
            # think it has something to do with how the API treats
            # microseconds on its date windows. Maybe it's possible to
            # drop data due to rounding errors or something like that?
            updated_at_max = updated_at_min + datetime.timedelta(days=date_window_size)
            if updated_at_max > stop_time:
                updated_at_max = stop_time
            while True:
                status_key = self.status_key or "status"
                query_params = {
                    "since_id": since_id,
                    self.replication_key + "_min": updated_at_min,
                    self.replication_key + "_max": updated_at_max,
                    "limit": self.results_per_page,
                    status_key: "any"
                }

                try:
                    with metrics.http_request_timer(self.name):
                        objects = self.call_api(query_params)
                except pyactiveresource.connection.ServerError:
                    if self.reduce_page_size():
                        continue
                    raise

                for obj in objects:
                    if obj.id < since_id:
                        # This verifies the api behavior expectation we
                        # have that all results actually honor the
                        # since_id parameter.
                        raise OutOfOrderIdsError("obj.id < since_id: {} < {}".format(
                            obj.id, since_id))
                    yield obj

                # You know you're at the end when the current page has
                # less than the request size limits you set.
                if len(objects) < self.results_per_page:
                    # Save the updated_at_max as our bookmark as we've synced all rows up in our
                    # window and can move forward. Also remove the since_id because we want to
                    # restart at 1.
                    Context.state.get('bookmarks', {}).get(self.name, {}).pop('since_id', None)
                    self.update_bookmark(utils.strftime(updated_at_max))
                    break

                if objects[-1].id != max([o.id for o in objects]):
                    # This verifies the api behavior expectation we have
                    # that all pages are internally ordered by the
                    # `since_id`.
                    raise OutOfOrderIdsError("{} is not the max id in objects ({})".format(
                        objects[-1].id, max([o.id for o in objects])))
                since_id = objects[-1].id

                # Put since_id into the state.
                self.update_bookmark(since_id, bookmark_key='since_id')

            updated_at_min = updated_at_max

    def sync(self):
        """Yield's processed SDK object dicts to the caller.

        This is the default implementation. Get's all of self's objects
        and calls to_dict on them with no further processing.
        """
        for obj in self.get_objects():
            yield obj.to_dict()
