"""
Compatibility facade redirecting to golem.events.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""
import sys
import golem.events
from golem.events import *  # noqa: F401, F403

sys.modules[__name__] = golem.events