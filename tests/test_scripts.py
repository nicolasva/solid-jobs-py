"""Ruby, Python and Node.js servers share one Redis: the scripts must be the ones of the Ruby version, byte for byte."""
import hashlib
import unittest

from solid_jobs import claim, publication_barrier, quarantine, recovery, timer

FINGERPRINTS = {
    claim: {
        "RESERVE": "84e4c8578de230716dde2d81c5c17c7f3d7b345e",
        "POP_READY": "9039d286eb3ff1ee80a4949823a24922f0a4d42a",
        "REGISTER": "8471ae104cf054a911b2140229322a5df9410d1c",
        "ACK": "f9feeee06162630743dacd8375d93c462c9f0376",
        "REQUEUE": "7c4cd2668dd8525962d2692e8752a4f14be9dfb4",
        "STOPPING": "cbf1076a3baf87ebeb03ed5e06c3a2d8f5fa9445",
    },
    timer: {
        "PROMOTE": "a54fe6e055fea05f381ef36811620559a4596fff",
        "QUARANTINE": "86ab61335cf147fdf5b9c6e8444b6fe0fae0c90c",
    },
    quarantine: {
        "FROM_LIST": "504988cb7c4d1f9e900c9f031c97c2433e905c08",
        "POSTPONE": "b7f7feea0431fcf5591edc9433840f925a6b7449",
    },
    recovery: {"RESTORE_ONE": "84ad4d25d8359ee37cd1afe2e7f660d815d126b3"},
    publication_barrier: {"RELEASE": "ea299fcab1c5af6db813be73b0ece3c373c87ddf"},
}


class ScriptsTest(unittest.TestCase):
    def test_the_scripts_are_those_of_solid_jobs_0_12_0_for_ruby(self):
        for module, scripts in FINGERPRINTS.items():
            for name, fingerprint in scripts.items():
                self.assertEqual(hashlib.sha1(getattr(module, name).encode()).hexdigest(), fingerprint, name)


if __name__ == "__main__":
    unittest.main()
