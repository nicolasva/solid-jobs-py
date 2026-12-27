"""The command with a short grace, for the tests of its end."""
import sys

from solid_jobs import console


class QuickConductor(console.Conductor):
    def __init__(self, config):
        super().__init__(config, stop_grace=0.5)


if __name__ == "__main__":
    console.Conductor = QuickConductor
    sys.exit(console.main(sys.argv[1:]))
