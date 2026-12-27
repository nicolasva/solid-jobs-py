"""A module that the workers cannot import: only the main interpreter can."""
from concurrent import interpreters

if interpreters.get_current() != interpreters.get_main():
    raise RuntimeError("no such setting")
