import unittest
from concurrent.futures import ThreadPoolExecutor

from demo import client, running


class HistogramTests(unittest.TestCase):
    def test_invalid_and_valid_replacement_keep_connection(self):
        with running() as address, client(address) as send:
            for value in (3, 10, 12, 21):
                send("sample", value=value)
            before = send("snapshot")
            self.assertEqual(before["counts"], [1, 2, 1])
            self.assertIn("error", send("replace", expected_version=1, edges=[5, 20]))
            self.assertEqual(send("snapshot"), before)
            after = send("replace", expected_version=1, edges=[20, 22])
            self.assertEqual(after, {"counts": [3, 1, 0], "edges": [20, 22], "version": 2})
            self.assertIn("error", send("replace", expected_version=1, edges=[]))
            self.assertEqual(send("snapshot"), after)

    def test_parallel_samples_and_replacement_preserve_total(self):
        with running() as address, client(address) as send, ThreadPoolExecutor() as pool:
            def submit(value):
                with client(address) as add:
                    for _ in range(20):
                        add("sample", value=value)
            writers = [pool.submit(submit, value) for value in (2, 10, 20, 25)]
            self.assertEqual(send("replace", expected_version=1, edges=[20])["version"], 2)
            for writer in writers:
                writer.result(timeout=5)
            self.assertEqual(send("snapshot")["counts"], [40, 40])

    def test_empty_retired_bucket_can_be_split(self):
        with running(retain=0) as address, client(address) as send:
            send("sample", value=3)
            self.assertEqual(send("replace", expected_version=1, edges=[10, 15, 20])["counts"], [1, 0, 0, 0])

    def test_bad_request_keeps_service_available(self):
        with running() as address, client(address) as send:
            self.assertIn("error", send("sample", value=True))
            self.assertEqual(send("snapshot")["counts"], [0, 0, 0])
