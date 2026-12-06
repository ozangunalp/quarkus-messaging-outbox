-- Seeds the bucket count the tests run with, so that the test refusing another count doesn't depend on test order.
INSERT INTO tandem_meta (key, value) VALUES ('bucket_count', '256');
