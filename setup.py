"""Build the required C++ engine and optional legacy C callback rings."""

from __future__ import annotations

import sys

from setuptools import Extension, setup

cpp_flags = (
    ["/std:c++20", "/Zc:__cplusplus", "/O2", "/EHsc"]
    if sys.platform == "win32"
    else ["-std=c++20", "-O3", "-pthread"]
)
extensions = [
    Extension(
        "xuntrade_omsems._dual_v2",
        ["native/src/dual_channel_v2/transport.cpp", "native/src/dual_channel_v2/owner.cpp",
         "native/src/dual_channel_v2/persistence.cpp", "native/src/dual_channel_v2/benchmark.cpp",
         "native/src/dual_channel_v2/waiter.cpp",
         "native/src/dual_channel_v2/python.cpp"],
        include_dirs=["native/include", "native/third_party/boost"],
        language="c++",
        extra_compile_args=cpp_flags,
        extra_link_args=[] if sys.platform == "win32" else ["-pthread"],
    ),
    Extension(
        "xuntrade_omsems._native",
        [
            "native/src/kernels.cpp",
            "native/src/compute_budget.cpp",
            "native/src/journal_channel.cpp",
            "native/src/journal_channel_python.cpp",
            "native/src/python_module.cpp",
        ],
        include_dirs=["native/include", "native/third_party"],
        language="c++",
        extra_compile_args=cpp_flags,
        extra_link_args=[] if sys.platform == "win32" else ["-pthread"],
    ),
    Extension(
        "emt_gateway._fastspi",
        ["native/fastspi_ring.c"],
        extra_compile_args=["/std:c11"] if sys.platform == "win32" else ["-std=c11"],
        optional=True,
    ),
]
if sys.platform.startswith("linux"):
    extensions.append(
        Extension(
            "xuanling_tradecore._fastspi_v2",
            ["native/fastspi_v2_ring.c"],
            extra_compile_args=["-std=c11"],
            optional=True,
        )
    )


setup(
    ext_modules=extensions,
)
