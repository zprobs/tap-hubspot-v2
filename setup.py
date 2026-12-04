#!/usr/bin/env python

from setuptools import find_packages, setup

with open("README.md", encoding="utf-8") as readme:
    long_description = readme.read()

setup(
    name="tap-hubspot-v2",
    version="0.1.0",
    description="Singer.io tap that reads HubSpot CRM changes from the Webhooks Journal as partial records",
    long_description=long_description,
    long_description_content_type="text/markdown",
    author="HubSpot",
    url="https://github.com/zprobs/tap-hubspot-v2",
    license="AGPL-3.0-only",
    classifiers=[
        "Programming Language :: Python :: 3 :: Only",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Programming Language :: Python :: 3.13",
        "License :: OSI Approved :: GNU Affero General Public License v3",
    ],
    python_requires=">=3.9",
    install_requires=[
        "singer-python==6.1.1",
        "requests==2.32.5",
        # The journal file download cap relies on its bounded decompression.
        "urllib3>=2.6.3,<3",
        "backoff==2.2.1",
        "python-dateutil>=2.8,<3",
    ],
    extras_require={
        # The last pytest and pylint that run on Python 3.9.
        "test": [
            "pytest==8.4.2",
            "pylint==3.3.9",
        ],
    },
    entry_points="""
        [console_scripts]
        tap-hubspot-v2=tap_hubspot_v2:main
    """,
    packages=find_packages(exclude=["tests", "tests.*", "tools", "tools.*"]),
    package_data={"tap_hubspot_v2": ["schemas/*.json"]},
)
