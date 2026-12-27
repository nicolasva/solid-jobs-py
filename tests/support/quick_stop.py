"""The command with a shorter grace, for the tests of its end."""
import sys

from solid_jobs import console


class QuickConductor(console.Conductor):
    def __init__(self, config):
        super().__init__(config, stop_grace=4.0)


if __name__ == "__main__":
    console.Conductor = QuickConductor
    sys.exit(console.main(sys.argv[1:]))
