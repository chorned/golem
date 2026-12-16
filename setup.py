#!/usr/bin/env python3
"""
setup.py
Golem: Autonomous Fleet Chief of Staff.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""
try:
    from setuptools import setup, find_packages
except ImportError:
    def setup(*args, **kwargs):
        pass
    def find_packages(*args, **kwargs):
        return ["golem"]

setup(
    name="golem",
    version="2.2.0",
    description="Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.",
    long_description="Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.",
    packages=find_packages(include=["golem*"]),
    py_modules=["app"],
    entry_points={
        "console_scripts": [
            "golem=golem.cli:main",
        ],
    },
)
