import os
import time
import unittest

from common.security import (ConnectionLimiter, RateLimiter, compute_mac, make_nonce, safe_data_path,
                             verify_mac)
from tests.helpers import make_reviews, tmpdir


class SecurityTests(unittest.TestCase):
    def test_mac(self):
        nonce = make_nonce()
        mac = compute_mac(b"secret", nonce, "worker", "w1")
        self.assertTrue(verify_mac(b"secret", mac, nonce, "worker", "w1"))
        self.assertFalse(verify_mac(b"other", mac, nonce, "worker", "w1"))
        self.assertFalse(verify_mac(b"secret", mac, nonce, "admin", "w1"))     # role is bound
        self.assertNotEqual(make_nonce(), make_nonce())

    def test_rate_limiter_bans_then_expires(self):
        rl = RateLimiter(max_failures=3, window=10, ban_seconds=0.3)
        self.assertFalse(rl.record_failure("1.2.3.4"))
        self.assertFalse(rl.record_failure("1.2.3.4"))
        self.assertTrue(rl.record_failure("1.2.3.4"))
        self.assertTrue(rl.is_banned("1.2.3.4"))
        self.assertFalse(rl.is_banned("5.6.7.8"))
        time.sleep(0.4)
        self.assertFalse(rl.is_banned("1.2.3.4"))

    def test_success_resets_failures(self):
        rl = RateLimiter(3, 10, 5)
        rl.record_failure("ip"); rl.record_failure("ip")
        rl.record_success("ip")
        self.assertFalse(rl.record_failure("ip"))

    def test_connection_limiter(self):
        cl = ConnectionLimiter(max_total=3, max_per_ip=2)
        self.assertTrue(cl.try_acquire("a")); self.assertTrue(cl.try_acquire("a"))
        self.assertFalse(cl.try_acquire("a"))                                    # per-IP cap
        self.assertTrue(cl.try_acquire("b"))
        self.assertFalse(cl.try_acquire("c"))                                    # global cap
        cl.release("a")
        self.assertTrue(cl.try_acquire("c"))

    def test_safe_data_path(self):
        with tmpdir() as d:
            make_reviews(d, 10)
            self.assertTrue(safe_data_path("reviews.jsonl", d).endswith("reviews.jsonl"))
            for bad in ("../x", "/etc/passwd", "a/b", ".hidden", "missing.jsonl", "", "a" * 200):
                with self.assertRaises(ValueError, msg=bad):
                    safe_data_path(bad, d)
            os.symlink("/etc/hostname", os.path.join(d, "link.txt")) if hasattr(os, "symlink") else None
            if os.path.islink(os.path.join(d, "link.txt")):
                with self.assertRaises(ValueError):                              # symlink escaping data dir
                    safe_data_path("link.txt", d)


if __name__ == "__main__":
    unittest.main()
