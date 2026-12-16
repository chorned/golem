"""
Compatibility facade redirecting to golem.mouth.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""
import sys
import golem.mouth
from golem.mouth import *  # noqa: F401, F403

sys.modules[__name__] = golem.mouth