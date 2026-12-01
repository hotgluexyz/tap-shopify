import json
import unittest
from unittest import mock

from tap_shopify.context import Context
from tap_shopify.exceptions import RetryableAPIError, ShopifyError
from tap_shopify.graph_ql import (
    format_graphql_errors,
    is_retryable_graphql_error,
    raise_for_retryable_graphql_errors,
)

# Shape of the body Shopify returns (with HTTP 200) when it fails internally.
INTERNAL_ERROR_BODY = {
    "errors": [
        {
            "message": "Internal error. Looks like something went wrong on our end.\n"
                       "Request ID: c4f523a6-05d6-491d-b1be-714d405bf06a-1796055345 "
                       "(include this in support requests).",
            "extensions": {
                "code": "INTERNAL_SERVER_ERROR",
                "requestId": "c4f523a6-05d6-491d-b1be-714d405bf06a-1796055345",
            },
        }
    ]
}

ACCESS_DENIED_BODY = {
    "errors": [
        {
            "message": "Access denied for market field.",
            "extensions": {"code": "ACCESS_DENIED"},
        }
    ]
}

MARKET_PRICES_OK_BODY = {
    "data": {
        "market": {
            "id": "gid://shopify/Market/1",
            "priceList": {
                "currency": "EUR",
                "id": "gid://shopify/PriceList/1",
                "name": "EU",
                "prices": {
                    "nodes": [],
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                },
            },
        }
    }
}


class TestGraphQLErrorHelpers(unittest.TestCase):
    def test_internal_server_error_code_is_retryable(self):
        self.assertTrue(is_retryable_graphql_error(INTERNAL_ERROR_BODY["errors"][0]))

    def test_internal_error_message_without_code_is_retryable(self):
        error = {"message": "Internal error. Looks like something went wrong on our end."}
        self.assertTrue(is_retryable_graphql_error(error))

    def test_other_errors_are_not_retryable(self):
        self.assertFalse(is_retryable_graphql_error(ACCESS_DENIED_BODY["errors"][0]))
        self.assertFalse(is_retryable_graphql_error("Internal error"))

    def test_raise_for_retryable_graphql_errors_raises(self):
        with self.assertRaises(RetryableAPIError) as ctx:
            raise_for_retryable_graphql_errors(INTERNAL_ERROR_BODY, context="market 1")
        message = str(ctx.exception)
        self.assertIn("INTERNAL_SERVER_ERROR", message)
        self.assertIn("c4f523a6-05d6-491d-b1be-714d405bf06a-1796055345", message)
        self.assertIn("market 1", message)

    def test_raise_for_retryable_graphql_errors_ignores_other_errors(self):
        raise_for_retryable_graphql_errors(ACCESS_DENIED_BODY)
        raise_for_retryable_graphql_errors({"data": {}})
        raise_for_retryable_graphql_errors({"errors": "Not Found"})
        raise_for_retryable_graphql_errors(None)

    def test_format_graphql_errors_does_not_duplicate_request_id(self):
        message = format_graphql_errors(INTERNAL_ERROR_BODY["errors"])
        self.assertEqual(message.count("c4f523a6-05d6-491d-b1be-714d405bf06a-1796055345"), 1)


@mock.patch("time.sleep")
@mock.patch("tap_shopify.streams.base.get_valid_access_token", return_value=None)
@mock.patch("tap_shopify.streams.market_prices.GraphQL")
class TestMarketPricesRetry(unittest.TestCase):
    def setUp(self):
        Context.config = {"start_date": "2015-01-01T00:00:00Z"}
        self.stream = Context.stream_objects["market_prices"]()

    def test_internal_error_is_retried_then_succeeds(self, mock_graphql, _token, _sleep):
        mock_graphql.return_value.execute.side_effect = [
            json.dumps(INTERNAL_ERROR_BODY),
            json.dumps(INTERNAL_ERROR_BODY),
            json.dumps(MARKET_PRICES_OK_BODY),
        ]

        result = self.stream.get_market_price_lists("gid://shopify/Market/1", "cursor-8")

        self.assertEqual(result, MARKET_PRICES_OK_BODY)
        self.assertEqual(mock_graphql.return_value.execute.call_count, 3)
        # The retried request keeps the same cursor, so the sync resumes on the same page
        for call in mock_graphql.return_value.execute.call_args_list:
            self.assertEqual(call.args[1]["after"], "cursor-8")

    def test_non_retryable_error_is_raised_without_retry(self, mock_graphql, _token, _sleep):
        mock_graphql.return_value.execute.return_value = json.dumps(ACCESS_DENIED_BODY)

        with self.assertRaises(Exception) as ctx:
            self.stream.get_market_price_lists("gid://shopify/Market/1")

        self.assertNotIsInstance(ctx.exception, RetryableAPIError)
        self.assertIn("Access denied for market field.", str(ctx.exception))
        self.assertEqual(mock_graphql.return_value.execute.call_count, 1)


class TestShopifyErrorMessage(unittest.TestCase):
    def test_final_error_keeps_original_message(self):
        import tap_shopify
        with mock.patch("tap_shopify.utils.parse_args",
                        side_effect=RetryableAPIError("Shopify GraphQL internal error: boom")):
            with self.assertRaises(ShopifyError) as ctx:
                tap_shopify.main()
        self.assertIn("Shopify GraphQL internal error: boom", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
