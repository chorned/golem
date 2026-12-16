"""
Compatibility facade redirecting to golem.buffer.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""
import sys
import golem.buffer
from golem.buffer import *  # noqa: F401, F403

sys.modules[__name__] = golem.buffer