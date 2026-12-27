"""Ruby, Python and Node.js servers share one Redis: the scripts must be the ones of the Ruby version, byte for byte."""
import hashlib
import unittest

from solid_jobs import claim, publication_barrier, recovery, timer

FINGERPRINTS = {
    claim: {
        "RESERVE": "267150e85e9fcf4cd5ac5306e187185706d768fb",
        "POP_READY": "566439ecab76a7a3796d302dd320cb7193e5d830",
        "REGISTER": "8471ae104cf054a911b2140229322a5df9410d1c",
        "ACK": "647596b6683a3f6556626eab555efd34cad2ee28",
        "REQUEUE": "17f923edcb14eda0993c03123482e6e749a3e44c",
    },
    timer: {
        "PROMOTE": "a54fe6e055fea05f381ef36811620559a4596fff",
        "QUARANTINE": "86ab61335cf147fdf5b9c6e8444b6fe0fae0c90c",
    },
    recovery: {"RESTORE_ONE": "17fa586f8fd7533e6a37d2f763ad4b79ea0d5dff"},
    publication_barrier: {"RELEASE": "ea299fcab1c5af6db813be73b0ece3c373c87ddf"},
}


class ScriptsTest(unittest.TestCase):
    def test_the_scripts_are_those_of_solid_jobs_0_7_0_for_ruby(self):
        for module, scripts in FINGERPRINTS.items():
            for name, fingerprint in scripts.items():
                self.assertEqual(hashlib.sha1(getattr(module, name).encode()).hexdigest(), fingerprint, name)


if __name__ == "__main__":
    unittest.main()
