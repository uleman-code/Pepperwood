"""This package implements an interactive data ingest app for Pepperwood Preserve environmental sensor data.

Modules:
    config.py       Configuration management and logging setup
    layout.py       The Dash Mantine page elements and layout
    callbacks.py    The Dash callbacks that implement the page elements' behaviors
    helpers.py      Functions implementing actions that are independent of the Dash
                    environment, called by callbacks
"""

from ._version import __version__

__all__: list[str] = ['config', 'layout', 'callbacks', 'helpers', '__version__']
